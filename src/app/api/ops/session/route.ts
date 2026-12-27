import { NextResponse } from "next/server";
import {
  NO_STORE_HEADERS,
  OPS_SESSION_COOKIE,
  clearLoginFailures,
  createOpsSessionCookieValue,
  isLoginThrottled,
  recordLoginFailure,
  validateSameOrigin,
  verifyOpsTokenCandidate,
} from "@/lib/ops/auth";

function clientKey(req: Request): string {
  return (
    req.headers.get("x-forwarded-for")?.split(",")[0]?.trim() ||
    req.headers.get("x-real-ip")?.trim() ||
    "local"
  );
}

export async function POST(req: Request) {
  if (!validateSameOrigin(req)) {
    return NextResponse.json(
      { error: "Cross-origin request rejected" },
      { status: 403, headers: NO_STORE_HEADERS }
    );
  }

  const key = clientKey(req);
  if (isLoginThrottled(key)) {
    return NextResponse.json(
      { error: "Too many login attempts. Try again shortly." },
      { status: 429, headers: NO_STORE_HEADERS }
    );
  }

  const opsApiToken = process.env.OPS_API_TOKEN?.trim() || null;
  const opsSessionSecret = process.env.OPS_SESSION_SECRET?.trim() || null;

  let body: { token?: unknown } = {};
  try {
    body = (await req.json()) as { token?: unknown };
  } catch {
    return NextResponse.json(
      { error: "Invalid JSON body" },
      { status: 400, headers: NO_STORE_HEADERS }
    );
  }

  const candidate = typeof body.token === "string" ? body.token : "";
  const verified = verifyOpsTokenCandidate(candidate, opsApiToken, opsSessionSecret);
  if (!verified.ok) {
    if (verified.status === 401) recordLoginFailure(key);
    return NextResponse.json(
      { error: verified.error },
      { status: verified.status, headers: NO_STORE_HEADERS }
    );
  }

  clearLoginFailures(key);
  const cookieVal = createOpsSessionCookieValue(opsSessionSecret!);
  const res = NextResponse.json({ ok: true }, { headers: NO_STORE_HEADERS });
  res.cookies.set(OPS_SESSION_COOKIE, cookieVal, {
    httpOnly: true,
    sameSite: "strict",
    secure: process.env.NODE_ENV === "production",
    path: "/",
    maxAge: 8 * 60 * 60,
  });
  return res;
}

export async function DELETE(req: Request) {
  if (!validateSameOrigin(req)) {
    return NextResponse.json(
      { error: "Cross-origin request rejected" },
      { status: 403, headers: NO_STORE_HEADERS }
    );
  }
  const res = NextResponse.json({ ok: true }, { headers: NO_STORE_HEADERS });
  res.cookies.set(OPS_SESSION_COOKIE, "", {
    httpOnly: true,
    sameSite: "strict",
    secure: process.env.NODE_ENV === "production",
    path: "/",
    maxAge: 0,
  });
  return res;
}
