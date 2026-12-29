import { useEffect, useState } from "react";

export interface Replica {
	shard: number;
	ready: boolean;
	dispatch: boolean;
	draining: boolean;
	term: number;
	commit: number;
	applied: number;
	lag: number;
	wal_used: number;
	wal_limit: number;
	snapshot_index: number;
	snapshot_running: boolean;
	snapshot_failures: number;
	completions: number;
}
interface NodeInfo {
	id: number;
	client_addr: string;
	zone: string;
	ready: boolean;
	draining: boolean;
	replicas: Replica[] | null;
}
interface Shard {
	id: number;
	leader: number;
	roles: Record<number, string>;
	local: Replica | null;
}
export interface Cluster {
	cluster_id: string;
	version: string;
	node: number;
	epoch: number;
	nodes: NodeInfo[];
	shards: Shard[];
	missing_nodes: number[];
}
export interface Summary {
	monitors: number;
	due: number;
	oldest_overdue_ms: number;
	kinds: {
		kind: string;
		counts: Record<string, number>;
		due: number;
		overdue_ms: number;
	}[];
	jobs: Record<string, number>;
	held: { failure: number; terminal: number };
	budget: { unfinished: number; capacity: number };
}
export interface Pool {
	name: string;
	owner: number;
	usage: null | {
		used: number;
		limit: number;
		per_second: number;
		capacity: number;
		rate: number;
		circuit_wait: number;
		circuit: string;
	};
}
export interface Worker {
	node: number;
	session: {
		id: string;
		shard: number;
		active: number;
		max_credits: number;
		kinds: string[];
		draining: boolean;
		heartbeat_ms: number;
	};
}
export interface List<T> {
	items: T[];
	missing_nodes: number[];
}
export interface Row {
	id: string;
	kind: string;
	phase: string;
	condition: string;
	cadence: string;
	hold: string;
	active: number;
	next_due_ms: number | null;
	accepted_index: number;
	submitted_ms: number;
	unfinished: boolean;
}
export type Action = (label: string, path: string, body?: object) => void;

export async function request<T>(
	path: string,
	key = "",
	body?: object,
	signal?: AbortSignal,
): Promise<T> {
	const response = await fetch(`/api/v1/${path}`, {
		signal,
		redirect: "error",
		cache: "no-store",
		credentials: "omit",
		...(key
			? {
					method: "POST",
					headers: {
						Authorization: `Bearer ${key}`,
						"Content-Type": "application/json",
					},
					body: body ? JSON.stringify(body) : undefined,
				}
			: {}),
	});
	if (!response.ok) {
		const data = await response.json().catch(() => ({}));
		if (data.error === "not_leader")
			throw Error(
				`Open the console on node ${data.leader_node_id || "with a serving leader"} for shard ${data.shard_id}.`,
			);
		throw Error(data.error || `Request failed (HTTP ${response.status}).`);
	}
	return key ? (undefined as T) : response.json();
}
export function useLive<T>(path: string, tick: number) {
	const [result, set] = useState<{
		path: string;
		tick?: number;
		value?: T;
		error?: string;
	}>({
		path,
	});
	useEffect(() => {
		if (!path) return;
		const controller = new AbortController();
		const timeout = setTimeout(() => controller.abort(), 8000);
		let current = true;
		request<T>(path, "", undefined, controller.signal)
			.then((value) => {
				if (current) set({ path, value, tick });
			})
			.catch((err) => {
				if (current)
					set({
						path,
						error: controller.signal.aborted
							? "Request timed out. Refresh to retry."
							: err.message,
					});
			})
			.finally(() => clearTimeout(timeout));
		return () => {
			current = false;
			controller.abort();
			clearTimeout(timeout);
		};
	}, [path, tick]);
	return result.path === path ? result : { path };
}
export function bytes(n: number) {
	if (n >= 2 ** 30) return `${(n / 2 ** 30).toFixed(2)} GiB`;
	if (n >= 2 ** 20) return `${(n / 2 ** 20).toFixed(1)} MiB`;
	return `${(n / 1024).toFixed(1)} KiB`;
}
export const count = (n: number) => n.toLocaleString("en-US");
export const duration = (n: number) =>
	n >= 60000
		? `${Math.floor(n / 60000)}m ${Math.floor(n / 1000) % 60}s`
		: `${(n / 1000).toFixed(1)}s`;
export function totals(c: Cluster) {
	const replicas = c.nodes.flatMap((n) => n.replicas ?? []);
	return {
		ready: c.nodes.filter((n) => n.ready).length,
		lag: Math.max(0, ...replicas.map((r) => r.lag)),
		completed: replicas.reduce((n, r) => n + r.completions, 0),
		used: replicas.reduce((n, r) => n + r.wal_used, 0),
		limit: replicas.reduce((n, r) => n + r.wal_limit, 0),
	};
}
