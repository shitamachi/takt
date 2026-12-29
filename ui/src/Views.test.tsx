import { renderToStaticMarkup } from "react-dom/server";
import { it, expect, vi } from "vitest";
import { Overview, Missing } from "./Views";
import type { Cluster, Replica } from "./api";

function view(locked: boolean, shard = 1) {
	const local: Replica = {
		shard,
		ready: true,
		draining: false,
		dispatch: true,
		term: 5,
		commit: 300,
		applied: 299,
		lag: 1,
		wal_used: 1024,
		wal_limit: 2048,
		snapshot_index: 298,
		snapshot_running: false,
		snapshot_failures: 0,
		completions: 42,
	};
	const cluster: Cluster = {
		cluster_id: "local",
		node: 1,
		version: "1",
		epoch: 1,
		missing_nodes: [],
		nodes: [
			{
				id: 1,
				client_addr: "",
				zone: "",
				ready: true,
				draining: false,
				replicas: [local],
			},
		],
		shards: [{ id: shard, leader: 1, roles: { 1: "Leader" }, local }],
	};
	return renderToStaticMarkup(
		<Overview
			id={shard}
			cluster={cluster}
			locked={locked}
			setId={vi.fn()}
			act={vi.fn()}
			tick={0}
		/>,
	);
}

it("disables all three mutation controls until unlocked", () => {
	const html = view(true);
	expect(html.match(/<button[^>]*disabled/g)).toHaveLength(3);
	expect(html).toContain("50%");
	expect(html).toContain("Node 1, shard 1, Leader");
	expect(view(false)).not.toContain("disabled");
});
it("keeps dispatch off metadata and reports missing voters", () => {
	expect(view(false, 0)).not.toContain("Pause dispatch");
	expect(renderToStaticMarkup(<Missing nodes={[2, 3]} />)).toContain("2, 3");
});
