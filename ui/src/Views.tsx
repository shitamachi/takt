import { useEffect, useState, type ReactNode } from "react";
import {
	ArrowLeft,
	ArrowRight,
	Database,
	Server,
	Activity,
	Layers3,
} from "lucide-react";
import {
	type Action,
	type Cluster,
	type Summary,
	type Pool,
	type Worker,
	type List,
	type Row,
	bytes,
	duration,
	count,
	totals,
	useLive,
} from "./api";

export function Notice({ error }: { error?: string }) {
	return error ? (
		<p className="warning" role="alert">
			{error}
		</p>
	) : (
		<p className="muted" role="status">
			Reading live state…
		</p>
	);
}
export function Missing({ nodes }: { nodes: number[] }) {
	return nodes.length ? (
		<Notice
			error={`Partial results. No response from node ${nodes.join(", ")}.`}
		/>
	) : null;
}
function Grid({ heads, children }: { heads: string[]; children: ReactNode }) {
	return (
		<div className="scroll">
			<table>
				<thead>
					<tr>
						{heads.map((h) => (
							<th key={h}>{h}</th>
						))}
					</tr>
				</thead>
				<tbody>{children}</tbody>
			</table>
		</div>
	);
}
function Badge({ text }: { text: string }) {
	return (
		<span className="badge" data-state={text}>
			{text}
		</span>
	);
}
function Bar({ used, limit }: { used: number; limit: number }) {
	return (
		<div className="bar">
			<progress value={used} max={limit || 1} aria-label="Utilization" />
			{limit ? `${Math.round((100 * used) / limit)}%` : "—"}
		</div>
	);
}
function Empty() {
	return (
		<p className="muted">
			No records in this page. Check the filters or advance to the next page.
		</p>
	);
}
function Card({
	title,
	extra,
	children,
}: {
	title: string;
	extra?: ReactNode;
	children: ReactNode;
}) {
	return (
		<section>
			<div className="heading">
				<h2>{title}</h2>
				{extra}
			</div>
			{children}
		</section>
	);
}
type Props = {
	cluster: Cluster;
	id: number;
	setId: (n: number) => void;
	act: Action;
	locked: boolean;
	tick: number;
};
export function Overview({ cluster: c, id, setId, act, locked }: Props) {
	const { ready, lag, used, limit } = totals(c);
	const [last, setLast] = useState<{
		at: number;
		completed: number;
		rate?: number;
	}>();
	useEffect(() => {
		const at = Date.now();
		const completed = totals(c).completed;
		setLast((prev) => ({
			at,
			completed,
			rate:
				prev && prev.completed <= completed
					? ((completed - prev.completed) * 1000) / Math.max(1, at - prev.at)
					: undefined,
		}));
	}, [c]);
	const shard = c.shards.find((s) => s.id === id);
	return (
		<>
			<div className="stats">
				<div>
					<Server />
					Ready nodes
					<strong>
						{ready} <small>of {c.nodes.length}</small>
					</strong>
				</div>
				<div>
					<Layers3 />
					Max apply lag
					<strong>
						{count(lag)} <small>entries</small>
					</strong>
				</div>
				<div>
					<Activity />
					Completions
					<strong>
						{last?.rate?.toFixed(1) ?? "—"} <small>/ second</small>
					</strong>
				</div>
				<div>
					<Database />
					WAL retained<strong>{bytes(used)}</strong>
					<Bar used={used} limit={limit} />
				</div>
			</div>
			<Card
				title="Replica placement"
				extra={
					<div className="legend">
						<span>Leader</span>
						<span>Follower</span>
						<span>Learner</span>
					</div>
				}
			>
				<div className="scroll">
					<table className="matrix">
						<thead>
							<tr>
								<th>Node</th>
								<th>Health</th>
								{c.shards.map((s) => (
									<th key={s.id}>{s.id === 0 ? "Meta" : s.id}</th>
								))}
								<th>Leaders</th>
							</tr>
						</thead>
						<tbody>
							{c.nodes.map((n) => (
								<tr key={n.id}>
									<td>
										<b>Node {n.id}</b>
										{n.id === c.node && <small> local</small>}
									</td>
									<td>
										<Badge
											text={
												n.draining
													? "Draining"
													: n.ready
														? "Ready"
														: "Unavailable"
											}
										/>
									</td>
									{c.shards.map((s) => {
										const role = s.roles[n.id];
										return (
											<td key={s.id}>
												<button
													type="button"
													title={`Node ${n.id}, shard ${s.id}, ${role}`}
													data-role={role}
													aria-pressed={s.id === id}
													onClick={() => setId(s.id)}
												>
													{role?.slice(0, 1)}
												</button>
											</td>
										);
									})}
									<td>{c.shards.filter((s) => s.leader === n.id).length}</td>
								</tr>
							))}
						</tbody>
					</table>
				</div>
			</Card>
			<Card
				title={`Shard ${id}${id === 0 ? " · Metadata" : ""}`}
				extra={
					<div className="tools">
						{id !== 0 && shard?.local && (
							<button
								type="button"
								disabled={locked}
								onClick={() =>
									act(
										shard.local?.dispatch
											? "Pause dispatch"
											: "Resume dispatch",
										`shards/${id}/dispatch`,
										{ enabled: !shard.local?.dispatch },
									)
								}
							>
								{shard.local.dispatch ? "Pause dispatch" : "Resume dispatch"}
							</button>
						)}
						<button
							type="button"
							disabled={locked || shard?.local?.snapshot_running}
							onClick={() => act("Take snapshot", `shards/${id}/snapshot`)}
						>
							Take snapshot
						</button>
					</div>
				}
			>
				<Grid
					heads={[
						"Node",
						"Role",
						"Term",
						"Commit",
						"Applied",
						"Lag",
						"WAL usage",
						"Snapshot",
						"Coverage",
						"Operator",
					]}
				>
					{c.nodes.map((n) => {
						const r = n.replicas?.find((v) => v.shard === id);
						return (
							<tr key={n.id}>
								<td>
									<b>Node {n.id}</b>
									<small className="block">
										{n.client_addr || "Local process"}
									</small>
								</td>
								<td>
									<Badge text={shard?.roles[n.id] ?? "Unknown"} />
								</td>
								{r ? (
									<>
										<td>{r.term}</td>
										<td>{count(r.commit)}</td>
										<td>{count(r.applied)}</td>
										<td>{r.lag}</td>
										<td>
											<Bar used={r.wal_used} limit={r.wal_limit} />
											<small>
												{bytes(r.wal_used)} / {bytes(r.wal_limit)}
											</small>
										</td>
										<td>
											{r.snapshot_running
												? "Running"
												: r.snapshot_failures
													? "Check failures"
													: r.snapshot_index
														? count(r.snapshot_index)
														: "None yet"}
										</td>
										<td>
											<Bar used={r.snapshot_index} limit={r.applied} />
										</td>
									</>
								) : (
									<td colSpan={7}>Unavailable</td>
								)}
								<td>
									<button
										type="button"
										disabled={locked || n.draining}
										onClick={() =>
											act(`Drain node ${n.id}`, `nodes/${n.id}/drain`)
										}
									>
										Drain
									</button>
								</td>
							</tr>
						);
					})}
				</Grid>
			</Card>
		</>
	);
}
export function Explorer({
	id,
	tick,
	act,
	locked,
	jobs,
}: Props & { jobs: boolean }) {
	const root = `shards/${id}`;
	const summary = useLive<Summary>(`${root}/summary`, tick);
	const [kind, setKind] = useState("");
	const [state, setState] = useState("");
	const [hold, setHold] = useState("");
	const [history, setHistory] = useState<string[]>([]);
	const [audit, setAudit] = useState(false);
	const resource = audit ? "requests" : jobs ? "jobs" : "monitors";
	const params = new URLSearchParams({ limit: "40" });
	if (!audit) {
		if (kind) params.set("kind", kind);
		if (state) params.set(jobs ? "phase" : "condition", state);
		if (hold) params.set("hold", hold);
	}
	const after = history.at(-1);
	if (after) params.set("after", after);
	const { value: page, error } = useLive<{
		items: Row[];
		after: string | null;
	}>(`${root}/${resource}?${params}`, tick);
	const s = summary.value;
	const states = jobs
		? [
				"Scheduled",
				"Running",
				"Cancelling",
				"Succeeded",
				"Skipped",
				"Failed",
				"Cancelled",
			]
		: [
				"Active",
				"Cooling",
				"Backoff",
				"Parked",
				"Paused",
				"Deleted",
				...new Set(
					s?.kinds.flatMap((k) =>
						Object.keys(k.counts).filter((v) => v.startsWith("Custom")),
					),
				),
			];
	return (
		<>
			{!s ? (
				<Notice error={summary.error} />
			) : jobs ? (
				<Card
					title="Job phases"
					extra={`${count(s.budget.unfinished)} unfinished`}
				>
					<div className="phases">
						{states.map((p) => (
							<button
								type="button"
								key={p}
								onClick={() => {
									setState(p);
									setHistory([]);
									setAudit(false);
								}}
							>
								{p}
								<b>{count(s.jobs[p] ?? 0)}</b>
							</button>
						))}
					</div>
					<p>
						Awaiting acknowledgement　{count(s.held.failure)} failures　
						{count(s.held.terminal)} terminals
					</p>
				</Card>
			) : (
				<Card
					title={`${count(s.monitors)} monitors`}
					extra={`${count(s.due)} due　 Oldest overdue ${duration(s.oldest_overdue_ms)}`}
				>
					<Grid heads={["Kind", ...states, "Due", "Oldest overdue"]}>
						{s.kinds.map((k) => (
							<tr key={k.kind}>
								<td>
									<b>{k.kind}</b>
								</td>
								{states.map((p) => (
									<td key={p}>{count(k.counts[p] ?? 0)}</td>
								))}
								<td>{count(k.due)}</td>
								<td>{duration(k.overdue_ms)}</td>
							</tr>
						))}
					</Grid>
				</Card>
			)}
			<Card
				title={audit ? "Request receipts" : jobs ? "Jobs" : "Cadences"}
				extra={
					jobs && (
						<button
							type="button"
							onClick={() => {
								setAudit(!audit);
								setHistory([]);
							}}
						>
							{audit ? "Browse jobs" : "Request receipts"}
						</button>
					)
				}
			>
				{!audit && (
					<div className="tools filters">
						<input
							aria-label="Kind"
							value={kind}
							placeholder="Filter by kind"
							onChange={(e) => {
								setKind(e.target.value);
								setHistory([]);
							}}
						/>
						<select
							aria-label="Status"
							value={state}
							onChange={(e) => {
								setState(e.target.value);
								setHistory([]);
							}}
						>
							<option value="">All {jobs ? "phases" : "conditions"}</option>
							{states.map((p) => (
								<option key={p}>{p}</option>
							))}
						</select>
						{jobs && (
							<select
								aria-label="Hold"
								value={hold}
								onChange={(e) => {
									setHold(e.target.value);
									setHistory([]);
								}}
							>
								<option value="">All holds</option>
								<option value="failure">Held failure</option>
								<option value="terminal">Held terminal</option>
							</select>
						)}
					</div>
				)}
				{!page ? (
					<Notice error={error} />
				) : (
					<>
						{page.items.length ? (
							<Grid
								heads={
									audit
										? ["Job ID", "Submitted", "Accepted index", "Result"]
										: jobs
											? ["Job ID", "Kind", "Phase", "Hold", "Operator"]
											: [
													"Monitor ID",
													"Kind",
													"Condition",
													"Cadence",
													"Next due",
													"Operator",
												]
								}
							>
								{page.items.map((r) => {
									const action = jobs
										? "cancel"
										: r.condition === "Paused"
											? "resume"
											: "pause";
									return (
										<tr key={r.id}>
											<td className="font-mono">{r.id}</td>
											{audit ? (
												<>
													<td>{new Date(r.submitted_ms).toLocaleString()}</td>
													<td>{r.accepted_index}</td>
													<td>{r.phase}</td>
												</>
											) : (
												<>
													<td>{r.kind}</td>
													<td>
														<Badge text={jobs ? r.phase : r.condition} />
													</td>
													<td>{jobs ? r.hold || "—" : r.cadence}</td>
													{!jobs && (
														<td>
															{r.next_due_ms === null
																? "—"
																: new Date(r.next_due_ms).toLocaleString()}
														</td>
													)}
													<td>
														<button
															type="button"
															className="capitalize"
															disabled={
																locked ||
																(jobs
																	? !r.unfinished
																	: r.condition === "Deleted" || r.active > 0)
															}
															onClick={() =>
																act(
																	`${action} ${r.id}`,
																	`${root}/${resource}/${r.id}/${action}`,
																)
															}
														>
															{action}
														</button>
													</td>
												</>
											)}
										</tr>
									);
								})}
							</Grid>
						) : (
							<Empty />
						)}
						<div className="tools footer">
							<button
								type="button"
								disabled={!history.length}
								onClick={() => setHistory(history.slice(0, -1))}
							>
								<ArrowLeft /> Previous
							</button>
							Page {history.length + 1}
							<button
								type="button"
								disabled={!page.after}
								onClick={() => {
									if (page.after) setHistory([...history, page.after]);
								}}
							>
								Next <ArrowRight />
							</button>
						</div>
					</>
				)}
			</Card>
		</>
	);
}
export function Pools({ tick }: { tick: number }) {
	const { value, error } = useLive<List<Pool>>("governor/pools", tick);
	const [samples, set] = useState<{ time: number; items: Pool[] }[]>([]);
	useEffect(() => {
		if (value)
			set((s) => [...s.slice(-19), { time: Date.now(), items: value.items }]);
	}, [value]);
	if (!value) return <Notice error={error} />;
	return (
		<Card title="Resource pools" extra="Waiters by cause">
			<Missing nodes={value.missing_nodes} />
			{!value.items.length ? (
				<p>No resource pools configured.</p>
			) : (
				<Grid
					heads={[
						"Pool",
						"Owner",
						"Concurrency",
						"Refill / s",
						"Capacity",
						"Rate",
						"Circuit",
						"Breaker",
						"Last 20 polls",
					]}
				>
					{value.items.map(({ name, owner, usage: u }) => (
						<tr key={name}>
							<td>
								<b>{name}</b>
							</td>
							<td>Node {owner}</td>
							{u ? (
								<>
									<td>
										{u.used} / {u.limit}
										<Bar used={u.used} limit={u.limit} />
									</td>
									<td>{u.per_second || "Unlimited"}</td>
									<td>{u.capacity}</td>
									<td>{u.rate}</td>
									<td>{u.circuit_wait}</td>
									<td>
										<Badge text={u.circuit} />
									</td>
									<td>
										<div className="timeline">
											{samples.map(({ items, time }) => {
												const state =
													items.find((p) => p.name === name)?.usage?.circuit ??
													"Unknown";
												return (
													<span
														key={time}
														title={
															`${new Date(time).toLocaleTimeString()} ${state}`
														}
														data-state={state}
													/>
												);
											})}
										</div>
									</td>
								</>
							) : (
								<td colSpan={7}>Owner unavailable</td>
							)}
						</tr>
					))}
				</Grid>
			)}
		</Card>
	);
}
export function Workers({ tick }: { tick: number }) {
	const { value, error } = useLive<List<Worker>>("workers", tick);
	if (!value) return <Notice error={error} />;
	return (
		<Card title="Worker sessions" extra={`${value.items.length} connected`}>
			<Missing nodes={value.missing_nodes} />
			{!value.items.length ? (
				<p>
					No workers connected. Start a worker with advertised kinds to see
					sessions.
				</p>
			) : (
				<Grid
					heads={[
						"Worker",
						"Node",
						"Shard",
						"Kinds",
						"Credits",
						"Utilization",
						"Status",
						"Heartbeat age",
					]}
				>
					{value.items.map(({ node, session: s }) => (
						<tr key={`${node}/${s.shard}/${s.id}`}>
							<td>
								<b>{s.id}</b>
							</td>
							<td>{node}</td>
							<td>{s.shard}</td>
							<td>{s.kinds.join(", ")}</td>
							<td>
								{s.active} / {s.max_credits}
							</td>
							<td>
								<Bar used={s.active} limit={s.max_credits} />
							</td>
							<td>
								<Badge text={s.draining ? "Draining" : "Online"} />
							</td>
							<td>{duration(s.heartbeat_ms)}</td>
						</tr>
					))}
				</Grid>
			)}
		</Card>
	);
}
