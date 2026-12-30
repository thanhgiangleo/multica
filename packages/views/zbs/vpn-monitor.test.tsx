import { beforeEach, describe, expect, it, vi } from "vitest";
import { screen } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { setApiInstance } from "@multica/core/api";
import { renderWithI18n } from "../test/i18n";
import { VPNMonitorPage } from "./vpn-monitor";

const zbsRequest = vi.hoisted(() => vi.fn());
vi.mock("@multica/core/hooks", () => ({ useWorkspaceId: () => "workspace-1" }));
vi.mock("@multica/core/auth", () => ({
  useAuthStore: (selector: (s: unknown) => unknown) => selector({ user: { id: "user-1" } }),
}));
vi.mock("../layout/page-header", () => ({
  PageHeader: ({ children }: { children: React.ReactNode }) => <header>{children}</header>,
}));

function renderBoard(age: number) {
  zbsRequest.mockResolvedValue({ snapshot: {
    measured_at: new Date().toISOString(),
    age_seconds: age,
    incomplete: age > 600 ? ["node-b"] : [],
    targets: [
      { label: "Lab/edge-01", owner: "alice", group: "Lab", engine: "OpenVPN 2", state: "connected" },
      { label: "edge-02", group: "Lab", engine: "OpenVPN 3", state: "disconnected" },
      { label: "edge-04", group: "Lab", engine: "OpenVPN 3", state: "disconnected", vpn_profile: false, runtime: "missing" },
      { label: "edge-03", group: "Lab", engine: "OpenVPN 3", state: "connected", signal: "live" },
    ],
  } });
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return renderWithI18n(<QueryClientProvider client={client}><VPNMonitorPage /></QueryClientProvider>);
}

describe("VPN monitor board", () => {
  beforeEach(() => {
    zbsRequest.mockReset();
    setApiInstance({ zbsRequest } as never);
  });

  it("counts machines and keeps disconnected ones in their group", async () => {
    renderBoard(30);
    expect(await screen.findByTestId("vpn-count-connected")).toHaveTextContent("2");
    expect(screen.getByTestId("vpn-count-disconnected")).toHaveTextContent("1");
    expect(screen.getByTestId("vpn-count-unconfigured")).toHaveTextContent("1");
    expect(screen.getByText("edge-04").closest("li")).toHaveTextContent(/No VPN config.*No runtime/);
    expect(screen.getByRole("region", { name: "Lab" })).toHaveTextContent("edge-02");
    expect(screen.getByRole("region", { name: "Lab" })).toHaveTextContent(/alice.*edge-01/);
  });

  it("does not present old or partial data as current", async () => {
    renderBoard(3600);
    expect(await screen.findByText(/Unknown now \(last: VPN connected\)/)).toBeInTheDocument();
    expect(screen.getByText(/could not scan node-b/)).toBeInTheDocument();
    expect(screen.getByText("Live").closest("li")).not.toHaveTextContent("Unknown now");
  });
});
