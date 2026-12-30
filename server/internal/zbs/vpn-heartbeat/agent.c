/* Reports whether this machine's VPN tunnel is up over one kept-open WebSocket.
 * usage: agent <host> <port> <token-file> <a.b address prefix of the VPN> [ca-file]
 * Sends the tunnel state ("1" or "0") and three setup flags: VPN profile present
 * and runtime logged in (from the setup-flags helper), runtime daemon running.
 * It sends every 5 s, and at once when an interface or address changes. */
#include <arpa/inet.h>
#include <ctype.h>
#include <dirent.h>
#include <ifaddrs.h>
#include <linux/rtnetlink.h>
#include <net/if.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
#include <mbedtls/ctr_drbg.h>
#include <mbedtls/entropy.h>
#include <mbedtls/ssl.h>
#include <psa/crypto.h>

static mbedtls_entropy_context entropy;
static mbedtls_ctr_drbg_context drbg;
static mbedtls_x509_crt ca;
static mbedtls_ssl_config conf;
static mbedtls_ssl_context ssl;
static int fd = -1;
static unsigned long prefix;

static long now_ms(void) {
  struct timespec t;
  clock_gettime(CLOCK_MONOTONIC, &t);
  return t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

static int vpn_up(void) {
  struct ifaddrs *all, *i;
  int up = 0;
  if (getifaddrs(&all)) return 0;
  for (i = all; i; i = i->ifa_next) {
    if (!i->ifa_addr || i->ifa_addr->sa_family != AF_INET || strncmp(i->ifa_name, "tun", 3)) continue;
    unsigned long a = ntohl(((struct sockaddr_in *)i->ifa_addr)->sin_addr.s_addr);
    if ((i->ifa_flags & IFF_UP) && (i->ifa_flags & IFF_RUNNING) && (a >> 16) == prefix) up = 1;
  }
  freeifaddrs(all);
  return up;
}

/* Two characters written by setup-flags.sh; "?" when it has not run. */
static void read_flags(char *out) {
  char b[3] = {0};
  FILE *f = fopen("/run/zbs-setup/flags", "r");
  out[0] = out[1] = '?';
  if (!f) return;
  if (fread(b, 1, 2, f) == 2 && strchr("01", b[0]) && strchr("01", b[1])) out[0] = b[0], out[1] = b[1];
  fclose(f);
}

/* Whether some process is "multica* ... daemon"; command lines are world readable. */
static int daemon_running(void) {
  DIR *proc = opendir("/proc");
  struct dirent *entry;
  int found = 0;
  if (!proc) return 0;
  while (!found && (entry = readdir(proc))) {
    char path[280], line[1024];
    if (!isdigit((unsigned char)entry->d_name[0])) continue;
    snprintf(path, sizeof path, "/proc/%s/cmdline", entry->d_name);
    FILE *f = fopen(path, "r");
    if (!f) continue;
    size_t n = fread(line, 1, sizeof line - 1, f);
    fclose(f);
    line[n] = 0;
    const char *name = strrchr(line, '/');
    if (strncmp(name ? name + 1 : line, "multica", 7)) continue;
    for (size_t i = strlen(line) + 1; i < n && !found; i += strlen(line + i) + 1) found = !strcmp(line + i, "daemon");
  }
  closedir(proc);
  return found;
}

static int tx(void *c, const unsigned char *b, size_t n) {
  ssize_t r = send(*(int *)c, b, n, 0);
  return r < 0 ? -1 : (int)r;
}

static int rx(void *c, unsigned char *b, size_t n) {
  ssize_t r = recv(*(int *)c, b, n, 0);
  return r < 0 ? -1 : (int)r;
}

static int write_all(const unsigned char *b, size_t n) {
  while (n) {
    int r = mbedtls_ssl_write(&ssl, b, n);
    if (r == MBEDTLS_ERR_SSL_WANT_WRITE || r == MBEDTLS_ERR_SSL_WANT_READ) continue;
    if (r <= 0) return -1;
    b += r;
    n -= r;
  }
  return 0;
}

/* One masked client frame with a payload of at most 125 bytes. */
static int frame(int opcode, const unsigned char *payload, size_t n) {
  unsigned char out[131] = {0x80 | opcode, 0x80 | n};
  if (n > 125 || mbedtls_ctr_drbg_random(&drbg, out + 2, 4)) return -1;
  for (size_t i = 0; i < n; i++) out[6 + i] = payload[i] ^ out[2 + i % 4];
  return write_all(out, 6 + n);
}

static void drop(void) {
  if (fd < 0) return;
  mbedtls_ssl_free(&ssl);
  close(fd);
  fd = -1;
}

static int dial(const char *host, const char *port, const char *token) {
  struct addrinfo hints = {.ai_family = AF_INET, .ai_socktype = SOCK_STREAM}, *res;
  struct timeval wait = {10, 0};
  int user_timeout = 15000;
  if (getaddrinfo(host, port, &hints, &res)) return -1;
  fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &wait, sizeof wait);
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &wait, sizeof wait);
  setsockopt(fd, IPPROTO_TCP, TCP_USER_TIMEOUT, &user_timeout, sizeof user_timeout);
  int rc = connect(fd, res->ai_addr, res->ai_addrlen);
  freeaddrinfo(res);
  mbedtls_ssl_init(&ssl);
  if (rc || mbedtls_ssl_setup(&ssl, &conf) || mbedtls_ssl_set_hostname(&ssl, host)) goto fail;
  mbedtls_ssl_set_bio(&ssl, &fd, tx, rx, NULL);
  if (mbedtls_ssl_handshake(&ssl)) goto fail;
  char req[512];
  int n = snprintf(req, sizeof req,
                   "GET /api/zbs/vpn-heartbeat HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\n"
                   "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                   "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nUser-Agent: zbs-heartbeat\r\n\r\n",
                   host, token);
  if (n >= (int)sizeof req || write_all((unsigned char *)req, n)) goto fail;
  char res_head[2048];
  size_t got = 0;
  while (got < sizeof res_head - 1) {
    int r = mbedtls_ssl_read(&ssl, (unsigned char *)res_head + got, sizeof res_head - 1 - got);
    if (r == MBEDTLS_ERR_SSL_RECEIVED_NEW_SESSION_TICKET) continue;
    if (r <= 0) goto fail;
    got += r;
    res_head[got] = 0;
    if (strstr(res_head, "\r\n\r\n")) break;
  }
  if (got > 12 && !memcmp(res_head + 9, "101", 3)) return 0;
  fprintf(stderr, "upgrade refused: %.12s\n", got > 12 ? res_head : "no reply");
fail:
  drop();
  return -1;
}

int main(int argc, char **argv) {
  if (argc < 5) return 2;
  unsigned a, b;
  if (sscanf(argv[4], "%u.%u", &a, &b) != 2) return 2;
  prefix = a << 8 | b;
  char token[128] = {0};
  FILE *f = fopen(argv[3], "r");
  if (!f || !fgets(token, sizeof token, f)) return 2;
  fclose(f);
  token[strcspn(token, "\r\n")] = 0;
  signal(SIGPIPE, SIG_IGN);
  mbedtls_entropy_init(&entropy);
  mbedtls_ctr_drbg_init(&drbg);
  mbedtls_x509_crt_init(&ca);
  mbedtls_ssl_config_init(&conf);
  if (psa_crypto_init() || mbedtls_ctr_drbg_seed(&drbg, mbedtls_entropy_func, &entropy, NULL, 0) ||
      mbedtls_x509_crt_parse_file(&ca, argc > 5 ? argv[5] : "/etc/ssl/certs/ca-certificates.crt") < 0 ||
      mbedtls_ssl_config_defaults(&conf, MBEDTLS_SSL_IS_CLIENT, MBEDTLS_SSL_TRANSPORT_STREAM, MBEDTLS_SSL_PRESET_DEFAULT))
    return 1;
  mbedtls_ssl_conf_authmode(&conf, MBEDTLS_SSL_VERIFY_REQUIRED);
  mbedtls_ssl_conf_ca_chain(&conf, &ca, NULL);
  mbedtls_ssl_conf_rng(&conf, mbedtls_ctr_drbg_random, &drbg);

  int nl = socket(AF_NETLINK, SOCK_RAW, NETLINK_ROUTE);
  struct sockaddr_nl sa = {.nl_family = AF_NETLINK, .nl_groups = RTMGRP_LINK | RTMGRP_IPV4_IFADDR};
  if (bind(nl, (void *)&sa, sizeof sa)) return 1;
  long next = 0, retry = 1000, scan = 0;
  int running = 0;
  char sent[5] = "";
  for (;;) {
    if (fd < 0) {
      if (dial(argv[1], argv[2], token)) {
        sleep(retry / 1000);
        retry = retry < 16000 ? retry * 2 : 30000;
        continue;
      }
      next = 0;
      sent[0] = 0;
    }
    if (now_ms() >= scan) {
      running = daemon_running();
      scan = now_ms() + 5000;
    }
    char state[5] = {vpn_up() ? '1' : '0', '?', '?', running ? '1' : '0', 0};
    read_flags(state + 1);
    if (strcmp(state, sent) || now_ms() >= next) {
      if (frame(1, (const unsigned char *)state, 4)) {
        drop();
        continue;
      }
      memcpy(sent, state, sizeof sent);
      next = now_ms() + 5000;
      retry = 1000;
    }
    struct pollfd p[2] = {{nl, POLLIN, 0}, {fd, POLLIN, 0}};
    long left = next - now_ms();
    if (!mbedtls_ssl_get_bytes_avail(&ssl) && poll(p, 2, left > 0 ? left : 0) <= 0) continue;
    if (p[0].revents) {
      char events[4096];
      while (recv(nl, events, sizeof events, MSG_DONTWAIT) > 0) {}
    }
    if (p[1].revents || mbedtls_ssl_get_bytes_avail(&ssl)) {
      unsigned char in[256];
      int r = mbedtls_ssl_read(&ssl, in, sizeof in);
      if (r == MBEDTLS_ERR_SSL_WANT_READ || r == MBEDTLS_ERR_SSL_RECEIVED_NEW_SESSION_TICKET) continue;
      /* The server only ever sends control frames: answer a ping, reconnect on close. */
      if (r < 2 || (in[0] & 0x0f) == 8) drop(), sleep(1);
      else if ((in[0] & 0x0f) == 9 && (size_t)(in[1] & 0x7f) + 2 <= (size_t)r && frame(10, in + 2, in[1] & 0x7f)) drop();
    }
  }
}
