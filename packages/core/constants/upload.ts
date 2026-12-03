// One attachment on the single-shot upload endpoint.
export const MAX_FILE_SIZE = 100 * 1024 * 1024; // 100 MB

// One chat attachment. Larger files are uploaded in chunks, so the request
// body cap of an edge proxy in front of the app (Cloudflare: 100 MB on
// standard plans) does not apply. The backend accepts the same bound.
export const MAX_CHAT_FILE_SIZE = 500 * 1024 * 1024; // 500 MB

// Chat files above this are uploaded through the chunked endpoints instead of
// one POST /api/upload-file. The threshold stays below the smallest
// request-body cap a deployment may sit behind, with multipart overhead on
// top of the file size.
export const CHUNKED_UPLOAD_THRESHOLD = 64 * 1024 * 1024; // 64 MB
