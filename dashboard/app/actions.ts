"use server";

export type Delivery = {
  id: string;
  event_id: string;
  subscription_id: string;
  attempts: number;
  created_at: string;
  last_error: string | null;
  status: "pending" | "processing" | "retrying" | "delivered" | "failed";
};
type Result<T> = { data: T; error?: never } | { error: string; data?: never };

async function request<T>(path: string, body?: object): Promise<Result<T>> {
  const key = process.env.EVENTRELAY_API_KEY;
  if (!key)
    return {
      error:
        "Set EVENTRELAY_API_KEY in dashboard/.env.local and restart Next.js.",
    };
  const base = process.env.EVENTRELAY_API_URL || "http://127.0.0.1:3000";
  try {
    const res = await fetch(base.replace(/\/$/, "") + path, {
      method: body ? "POST" : "GET",
      headers: { "x-api-key": key, "Content-Type": "application/json" },
      body: JSON.stringify(body),
      cache: "no-store",
      redirect: "error",
      signal: AbortSignal.timeout(10000),
    });
    if (!res.ok) {
      if (res.status === 401)
        return { error: "Authentication failed. Check the dashboard API key." };
      if (res.status === 404)
        return {
          error: "Delivery not found or no longer failed. Refresh the list.",
        };
      if (res.status === 400 && path === "/subscriptions")
        return {
          error:
            "Check the event type and destination. Use an allowed HTTP or HTTPS host without credentials.",
        };
      return {
        error: "EventRelay rejected the request (HTTP " + res.status + ").",
      };
    }
    return { data: await res.json() };
  } catch {
    return {
      error:
        "Could not confirm a response from EventRelay. Check the API URL and connection.",
    };
  }
}
export async function deliveries() {
  return request<Delivery[]>("/deliveries");
}
export async function replay(id: string): Promise<Result<{ id: string }>> {
  if (!/^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(id))
    return { error: "Invalid delivery ID." };
  return request("/deliveries/" + id + "/replay", {});
}
export async function register(
  eventType: string,
  url: string,
): Promise<Result<{ id: string }>> {
  const result = await request<{ id: string; secret: string }>(
    "/subscriptions",
    { eventType, url },
  );
  // Keep the signing secret out of the browser.
  return result.data
    ? { data: { id: result.data.id } }
    : { error: result.error };
}
export async function publish(
  eventType: string,
  json: string,
): Promise<Result<{ eventId: string; duplicate: boolean }>> {
  let data: unknown;
  try {
    data = JSON.parse(json);
  } catch {
    return { error: "Enter valid JSON before publishing." };
  }
  return request("/events", { eventType, data });
}
