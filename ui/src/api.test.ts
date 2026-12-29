import { it, expect, vi, afterEach } from "vitest";
import { request, bytes, duration, totals, type Cluster } from "./api";
afterEach(() => {
	vi.unstubAllGlobals();
});
it("keeps credentials off read requests and refuses redirects", async () => {
	const fetch = vi.fn(async () => Response.json({ items: [] }));
	vi.stubGlobal("fetch", fetch);
	await request("workers");
	expect(fetch).toHaveBeenCalledWith(
		"/api/v1/workers",
		expect.objectContaining({ credentials: "omit", redirect: "error" }),
	);
	expect(fetch.mock.calls[0]).toHaveLength(2);
	expect(JSON.stringify(fetch.mock.calls)).not.toContain("Authorization");
});
it("sends credentials only on explicit changes", async () => {
	const fetch = vi.fn(async () => new Response(null, { status: 204 }));
	vi.stubGlobal("fetch", fetch);
	const key = crypto.randomUUID();
	await request("nodes/2/drain", key);
	expect(fetch).toHaveBeenCalledWith(
		"/api/v1/nodes/2/drain",
		expect.objectContaining({
			method: "POST",
			headers: expect.objectContaining({ Authorization: `Bearer ${key}` }),
		}),
	);
});
it("never replays a redirected operation", async () => {
	const fetch = vi.fn(async () =>
		Response.json(
			{ error: "not_leader", leader_node_id: 2, shard_id: 3 },
			{ status: 409 },
		),
	);
	vi.stubGlobal("fetch", fetch);
	await expect(
		request("shards/3/snapshot", crypto.randomUUID()),
	).rejects.toThrow(/node 2/);
	expect(fetch).toHaveBeenCalledOnce();
});
it("handles unavailable replicas and formats units", () => {
	expect(
		totals({ nodes: [{ replicas: null, ready: false }] } as Cluster),
	).toEqual({ ready: 0, lag: 0, completed: 0, used: 0, limit: 0 });
	expect(bytes(2 ** 30)).toBe("1.00 GiB");
	expect(duration(63000)).toBe("1m 3s");
});
