import { useState, useEffect, useRef } from "react";
import { createRoot } from "react-dom/client";
import {
	Layers,
	MonitorCheck,
	BriefcaseBusiness,
	Gauge,
	Network,
	RefreshCw,
	LockKeyhole,
	Unlock,
	ChevronRight,
} from "lucide-react";
import { type Cluster, type Action, request, useLive } from "./api";
import { Explorer, Overview, Pools, Workers, Notice, Missing } from "./Views";
import "./style.css";

const tabs = [
	["", "Cluster", "Cluster overview", Layers],
	["monitors", "Monitors", "Monitors & cadences", MonitorCheck],
	["jobs", "Jobs", "Jobs & requests", BriefcaseBusiness],
	["governor", "Governor", "Resource governor", Gauge],
	["workers", "Workers", "Connected workers", Network],
] as const;
function Console() {
	const [view, go] = useState(location.pathname.slice(1));
	const [poll, toggle] = useState(true);
	const [tick, refresh] = useState(0);
	const [id, setId] = useState(1);
	const [key, setKey] = useState("");
	const dialog = useRef<HTMLDialogElement>(null);
	const [notice, setNotice] = useState("");
	const [busy, setBusy] = useState(false);
	const { value: c, error } = useLive<Cluster>("cluster", tick);
	const tab = tabs.find((t) => t[0] === view) ?? tabs[0];
	useEffect(() => {
		const sync = () => go(location.pathname.slice(1));
		window.addEventListener("popstate", sync);
		return () => window.removeEventListener("popstate", sync);
	}, []);
	useEffect(() => {
		if (!poll) return;
		const timer = setInterval(() => refresh((v) => v + 1), 5000);
		return () => clearInterval(timer);
	}, [poll]);
	const act: Action = async (label, path, body) => {
		if (!key || busy || !window.confirm(`${label}?`)) return;
		setBusy(true);
		try {
			await request(path, key, body);
			setNotice("Operation accepted. Refresh to check the latest state.");
			refresh((v) => v + 1);
		} catch (e) {
			setNotice(
				e instanceof Error
					? e.message
					: "Request failed. Check the current node.",
			);
		} finally {
			setBusy(false);
		}
	};
	const selected = id === 0 && view !== "" ? 1 : id;
	const props = c && {
		cluster: c,
		tick,
		id: selected,
		setId,
		act,
		locked: !key || busy,
	};
	return (
		<>
			<header>
				<div className="shell flex items-center gap-6">
					<div className="brand">
						<svg
							role="img"
							aria-label="Takt mark"
							width="31"
							height="31"
							viewBox="0 0 32 32"
							fill="currentColor"
						>
							<title>Takt</title>
							<path d="M2 4h28v6H2zm11 8h6v16h-6zm-9 0h6v6H4zm18 0h6v10h-6z" />
						</svg>
						Takt
					</div>
					<nav>
						{tabs.map(([path, label, , Icon]) => (
							<a
								key={path}
								href={`/${path}`}
								aria-current={path === tab[0] ? "page" : undefined}
								onClick={(e) => {
									if (e.metaKey || e.ctrlKey) return;
									e.preventDefault();
									go(path);
									setNotice("");
									history.pushState(null, "", `/${path}`);
								}}
							>
								<Icon />
								{label}
							</a>
						))}
					</nav>
					<button
						type="button"
						className="unlock"
						onClick={() => {
							if (key) {
								setKey("");
								setNotice("");
							} else dialog.current?.showModal();
						}}
					>
						{key ? (
							<>
								<Unlock />
								Lock
							</>
						) : (
							<>
								<LockKeyhole />
								Unlock Operator Actions
							</>
						)}
					</button>
				</div>
			</header>
			<main className="shell">
				<div className="crumb">
					{c?.cluster_id ?? "Takt"}
					<ChevronRight />
					Node {c?.node ?? "—"} <ChevronRight />
					{key ? "Operator" : "Read only"}
					<span>v{c?.version ?? "—"}</span>
				</div>
				<div className="heading title">
					<h1>{tab[2]}</h1>
					<div className="tools">
						{c && view !== "workers" && view !== "governor" && (
							<select
								aria-label="Shard"
								value={selected}
								onChange={(e) => setId(Number(e.target.value))}
							>
								{c.shards
									.filter((s) => !view || s.id)
									.map((s) => (
										<option key={s.id} value={s.id}>
											Shard {s.id}
											{s.id === 0 ? " (Meta)" : ""}
										</option>
									))}
							</select>
						)}
						<label>
							<input
								type="checkbox"
								checked={poll}
								onChange={() => toggle(!poll)}
							/>{" "}
							Auto-refresh 5s
						</label>
						<button type="button" onClick={() => refresh((v) => v + 1)}>
							<RefreshCw />
							Refresh
						</button>
					</div>
				</div>
				{notice && (
					<div className="heading info" role="status">
						{notice}
						<button type="button" onClick={() => setNotice("")}>
							Dismiss
						</button>
					</div>
				)}
				{props ? (
					<>
						<Missing nodes={props.cluster.missing_nodes} />
						{view === "governor" ? (
							<Pools tick={tick} />
						) : view === "workers" ? (
							<Workers tick={tick} />
						) : view === "jobs" || view === "monitors" ? (
							<Explorer
								{...props}
								jobs={view === "jobs"}
								key={`${view}/${selected}`}
							/>
						) : (
							<Overview {...props} />
						)}
					</>
				) : (
					<Notice error={error} />
				)}
			</main>
			<dialog
				ref={dialog}
				onClose={(e) => e.currentTarget.querySelector("form")?.reset()}
			>
				<form
					autoComplete="off"
					onSubmit={(e) => {
						e.preventDefault();
						const input = e.currentTarget.querySelector("input");
						if (input?.value.trim()) {
							setKey(input.value.trim());
							dialog.current?.close();
						}
					}}
				>
					<h2>Unlock Operator Actions</h2>
					<p>
						The control credential stays in memory until you lock or reload this
						tab. Each change requires confirmation.
					</p>
					<input
						type="password"
						required
						aria-label="Control token"
						placeholder="Control token"
						autoComplete="off"
					/>
					<div className="tools">
						<button type="button" onClick={() => dialog.current?.close()}>
							Cancel
						</button>
						<button type="submit" className="primary">
							Unlock
						</button>
					</div>
				</form>
			</dialog>
		</>
	);
}
const root = document.getElementById("root");
if (root) createRoot(root).render(<Console />);
