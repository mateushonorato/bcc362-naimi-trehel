#!/usr/bin/env python3
"""
collect_metrics_tp3.py — Automação de Experimentos, Falhas Controladas e Métricas (TP3)
BCC362 — Sistemas Distribuídos | UFOP | Professor Joubert Lima

Executa a bateria completa exigida pela Seção 8 do TP3 (pelo menos 3 repetições
por cenário com sementes distintas), cobrindo:
  - baseline_no_fault         : Referência sem falhas
  - f2_m1_follower_idle       : F2 Momento 1 — Queda de seguidor sem operação + reintegração
  - f2_m1_leader_idle         : F2 Momento 1 — Queda de líder sem operação + eleição + reintegração
  - f2_m2_before_append       : F2 Momento 2a — Queda do líder pré-WAL + reenvio + reintegração
  - f2_m2_before_reply        : F2 Momento 2b — Queda do líder pós-commit/pré-ACK + deduplicação + reintegração
  - f2_m3_replication_conflict: F2 Momento 3a — Queda pós-WAL (rep=0) + conflito de log na reintegração
  - f2_m3_replication_partial : F2 Momento 3b — Queda durante replicação (rep=1) + NOOP commit + deduplicação
  - f2_quorum_loss            : Perda de quórum (2/3 caem) -> bloqueio seguro -> recuperação
  - f1_fencing_validation     : Validação de proteção contra escrita atrasada via fencing token (F1)

Exporta JSON completo, CSV consolidado e logs selecionados + relatórios do verifier.py.
"""

import argparse
import csv
import json
import os
import subprocess
import time
import urllib.error
import urllib.request

import verifier as tp3_verifier

OBSERVER_URL = "http://localhost:9000"
STORE_URLS = {
    "store1": "http://localhost:7001",
    "store2": "http://localhost:7002",
    "store3": "http://localhost:7003",
}
NODE1_URL = "http://localhost:8001"

INFRA_SERVICES = ["observer", "store1", "store2", "store3", "node1", "node2", "node3", "node4", "node5"]
CLIENT_SERVICES = ["client1", "client2", "client3", "client4", "client5"]


def run_cmd(cmd: str, env: dict | None = None, check: bool = True):
    full_env = os.environ.copy()
    if env:
        full_env.update(env)
    res = subprocess.run(
        cmd, shell=True, env=full_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    )
    if check and res.returncode != 0:
        raise RuntimeError(f"Comando falhou ({res.returncode}): {cmd}\nStderr: {res.stderr}")
    return res


def get_json(url: str, timeout: float = 1.5) -> dict | None:
    try:
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def post_json(url: str, payload: dict, timeout: float = 4.0) -> tuple[int, dict]:
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url, data=body, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            data = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            data = {"raw": raw}
        return e.code, data
    except Exception as e:
        return 0, {"error": str(e)}


def wait_for_http(url: str, timeout: float = 45.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if get_json(url, timeout=1.0) is not None:
            return True
        time.sleep(0.25)
    return False


def get_cluster_leaders(exclude: set[str] | None = None) -> list[tuple[int, str, dict]]:
    exclude = exclude or set()
    leaders = []
    for sid, url in STORE_URLS.items():
        if sid in exclude:
            continue
        st = get_json(f"{url}/store/status", timeout=0.6)
        if st and st.get("role") == "LEADER":
            leaders.append((int(st.get("term", 0)), sid, st))
    leaders.sort(reverse=True)
    return leaders


def wait_for_leader(
    min_term: int = 1, exclude: set[str] | None = None, timeout: float = 15.0
) -> tuple[str, int]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        leaders = get_cluster_leaders(exclude=exclude)
        if leaders:
            term, sid, _ = leaders[0]
            if term >= min_term:
                return sid, term
        time.sleep(0.1)
    raise TimeoutError(f"Nenhum líder Raft eleito (min_term={min_term}) em {timeout}s")


def get_followers(exclude: set[str] | None = None) -> list[str]:
    exclude = exclude or set()
    out = []
    for sid, url in STORE_URLS.items():
        if sid in exclude:
            continue
        st = get_json(f"{url}/store/status", timeout=0.6)
        if st and st.get("role") == "FOLLOWER":
            out.append(sid)
    return out


def wait_store_down(store_id: str, timeout: float = 30.0) -> float:
    url = STORE_URLS[store_id]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if get_json(f"{url}/store/status", timeout=0.5) is None:
            return time.monotonic()
        time.sleep(0.08)
    raise TimeoutError(f"{store_id} não caiu dentro de {timeout}s")


def wait_store_up_and_caught_up(store_id: str, leader_id: str, timeout: float = 20.0) -> float:
    url = STORE_URLS[store_id]
    l_url = STORE_URLS[leader_id]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st = get_json(f"{url}/store/status", timeout=0.6)
        lst = get_json(f"{l_url}/store/status", timeout=0.6)
        if st and lst:
            if (
                int(st.get("commit_index", 0)) >= int(lst.get("commit_index", 0))
                and int(st.get("counter", 0)) == int(lst.get("counter", 0))
            ):
                return time.monotonic()
        time.sleep(0.12)
    raise TimeoutError(f"{store_id} não convergiu após reintegração em {timeout}s")


def wait_clients_finished(expected_requests: int, timeout: float = 180.0) -> dict:
    deadline = time.monotonic() + timeout
    last_count = -1
    while time.monotonic() < deadline:
        rep = get_json(f"{OBSERVER_URL}/audit/report", timeout=1.5)
        if rep:
            total = int(rep.get("summary", {}).get("total_requests", 0))
            if total != last_count:
                print(f"    -> Progresso auditoria: {total}/{expected_requests} pedidos finalizados", flush=True)
                last_count = total
            if total >= expected_requests:
                return rep
        time.sleep(0.5)
    raise TimeoutError(f"Timeout aguardando {expected_requests} pedidos finalizados (último={last_count})")


def wait_min_committed(target_count: int, timeout: float = 45.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rep = get_json(f"{OBSERVER_URL}/audit/report", timeout=1.0)
        if rep and int(rep.get("summary", {}).get("committed", 0)) >= target_count:
            return
        time.sleep(0.2)
    raise TimeoutError(f"Timeout aguardando {target_count} pedidos confirmados")


def start_infra(env_vars: dict) -> None:
    run_cmd("docker compose down -v --remove-orphans", check=False)
    infra_str = " ".join(INFRA_SERVICES)
    run_cmd(f"docker compose up -d {infra_str}", env=env_vars)
    if not wait_for_http(f"{OBSERVER_URL}/stats", timeout=45):
        raise RuntimeError("Observer não respondeu")
    for sid, url in STORE_URLS.items():
        if not wait_for_http(f"{url}/store/status", timeout=45):
            raise RuntimeError(f"{sid} não respondeu")
    for i in range(1, 6):
        if not wait_for_http(f"http://localhost:{8000 + i}/status", timeout=45):
            raise RuntimeError(f"node{i} não respondeu")


def start_clients(env_vars: dict) -> None:
    cli_str = " ".join(CLIENT_SERVICES)
    run_cmd(f"docker compose up -d --no-deps {cli_str}", env=env_vars)


def save_selected_logs(scenario: str, rep_idx: int, verifier_report: dict) -> None:
    if rep_idx != 1:
        return
    os.makedirs("results/logs", exist_ok=True)
    res = run_cmd(
        "docker compose logs --no-color --timestamps observer store1 store2 store3 node1",
        check=False,
    )
    with open(f"results/logs/{scenario}.log", "w", encoding="utf-8") as f:
        f.write(res.stdout)
    with open(f"results/logs/{scenario}_verifier.json", "w", encoding="utf-8") as f:
        json.dump(verifier_report, f, indent=2, ensure_ascii=False)


def run_fencing_validation(rep_idx: int, seed: int) -> dict:
    env_vars = {
        "SYNC_ENABLED": "true",
        "SIMULATE_CS_SLEEP": "false",
        "RANDOM_SEED": str(seed),
    }
    try:
        start_infra(env_vars)
        leader_id, term = wait_for_leader()
        t_start = time.monotonic()

        # 3 escritas legítimas via node1 (fencing tokens 1, 2, 3)
        for seq in range(1, 4):
            req_id = f"f1seed-{seq:03d}"
            t0 = time.monotonic()
            code, resp = post_json(
                f"{NODE1_URL}/client/request",
                {"resource": "R", "request_id": req_id, "client_id": "f1seed"},
                timeout=10.0,
            )
            lat = round((time.monotonic() - t0) * 1000.0, 2)
            if code != 200:
                raise RuntimeError(f"Escrita legítima {req_id} falhou: {code} {resp}")
            post_json(
                f"{OBSERVER_URL}/audit/client",
                {
                    "event": "FINAL",
                    "client_id": "f1seed",
                    "request_id": req_id,
                    "seq": seq,
                    "outcome": "COMMITTED",
                    "attempts": 1,
                    "latency_ms": lat,
                    "r_value": resp.get("r_value"),
                    "fencing_token": resp.get("fencing_token"),
                },
            )

        # Escrita atrasada simulada com token antigo (override_fencing_token=1 < max=3)
        stale_req = "f1stale-001"
        t0 = time.monotonic()
        code_s, resp_s = post_json(
            f"{NODE1_URL}/client/request",
            {
                "resource": "R",
                "request_id": stale_req,
                "client_id": "f1stale",
                "override_fencing_token": 1,
            },
            timeout=10.0,
        )
        lat_s = round((time.monotonic() - t0) * 1000.0, 2)
        if code_s != 409 or resp_s.get("status") != "STALE_FENCING_TOKEN":
            raise RuntimeError(f"Esperado 409 STALE_FENCING_TOKEN, obtido {code_s} {resp_s}")
        post_json(
            f"{OBSERVER_URL}/audit/client",
            {
                "event": "FINAL",
                "client_id": "f1stale",
                "request_id": stale_req,
                "seq": 1,
                "outcome": "STALE_FENCING_TOKEN",
                "attempts": 1,
                "latency_ms": lat_s,
            },
        )

        # 1 escrita legítima posterior mostrando continuidade
        req4 = "f1seed-004"
        t0 = time.monotonic()
        code4, resp4 = post_json(
            f"{NODE1_URL}/client/request",
            {"resource": "R", "request_id": req4, "client_id": "f1seed"},
            timeout=10.0,
        )
        lat4 = round((time.monotonic() - t0) * 1000.0, 2)
        if code4 != 200:
            raise RuntimeError(f"Escrita pós-fencing falhou: {code4} {resp4}")
        post_json(
            f"{OBSERVER_URL}/audit/client",
            {
                "event": "FINAL",
                "client_id": "f1seed",
                "request_id": req4,
                "seq": 4,
                "outcome": "COMMITTED",
                "attempts": 1,
                "latency_ms": lat4,
                "r_value": resp4.get("r_value"),
            },
        )

        wall_time = round(time.monotonic() - t_start, 2)
        ver = tp3_verifier.collect_and_verify(
            OBSERVER_URL, list(STORE_URLS.values()), wait_converge_s=4.0, require_convergence=True
        )
        save_selected_logs("f1_fencing_validation", rep_idx, ver)

        return {
            "experiment": "f1_fencing_validation",
            "family": "F1",
            "repetition": rep_idx,
            "seed": seed,
            "num_requests": 5,
            "wall_time_s": wall_time,
            "downtime_ms": 0.0,
            "recovery_time_ms": 0.0,
            "reintegration_catchup_ms": 0.0,
            "initial_leader": leader_id,
            "initial_term": term,
            "final_leader": leader_id,
            "final_term": term,
            "verifier": ver,
        }
    finally:
        run_cmd("docker compose down -v --remove-orphans", check=False)


def run_single_experiment(
    scenario: str,
    rep_idx: int,
    num_requests: int,
    client_min: float,
    client_max: float,
) -> dict:
    seed = 42 + rep_idx * 10
    if scenario == "f1_fencing_validation":
        return run_fencing_validation(rep_idx, seed)

    expected_total = 5 * num_requests
    env_vars = {
        "SYNC_ENABLED": "true",
        "SIMULATE_CS_SLEEP": "false",
        "NUM_REQUESTS": str(num_requests),
        "CLIENT_MIN_SLEEP": str(client_min),
        "CLIENT_MAX_SLEEP": str(client_max),
        "RANDOM_SEED": str(seed),
        "CLIENT_TIMEOUT": "8.0",
        "CLIENT_MAX_RETRIES": "14",
        "STORE_WRITE_TIMEOUT": "4.5",
    }

    print("\n" + "=" * 84, flush=True)
    print(f"CENÁRIO: {scenario} | REP: {rep_idx} | SEED: {seed} | REQS: {expected_total}", flush=True)
    print("=" * 84, flush=True)

    downtime_ms = 0.0
    recovery_time_ms = 0.0
    reintegration_catchup_ms = 0.0
    final_leader = None
    final_term = 0

    try:
        start_infra(env_vars)
        init_leader, init_term = wait_for_leader()
        print(f"[*] Líder inicial: {init_leader} (term={init_term})", flush=True)

        wall_start = time.monotonic()

        if scenario == "baseline_no_fault":
            start_clients(env_vars)
            wait_clients_finished(expected_total)
            final_leader, final_term = wait_for_leader()

        elif scenario == "f2_m1_follower_idle":
            followers = get_followers()
            target = followers[0]
            print(f"[*] F2 M1 (Follower Idle): derrubando {target} antes da carga...", flush=True)
            post_json(f"{STORE_URLS[target]}/admin/fault", {"action": "crash"})
            wait_store_down(target)
            # Sem impacto de indisponibilidade no líder
            downtime_ms = 0.0
            recovery_time_ms = 0.0

            start_clients(env_vars)
            wait_min_committed(max(5, expected_total // 2))
            print(f"[*] Reintegrando {target}...", flush=True)
            t_reint = time.monotonic()
            run_cmd(f"docker compose start {target}")
            t_up = wait_store_up_and_caught_up(target, init_leader)
            reintegration_catchup_ms = round((t_up - t_reint) * 1000.0, 2)
            wait_clients_finished(expected_total)
            final_leader, final_term = wait_for_leader()

        elif scenario == "f2_m1_leader_idle":
            print(f"[*] F2 M1 (Leader Idle): derrubando {init_leader} antes da carga...", flush=True)
            t_crash = time.monotonic()
            post_json(f"{STORE_URLS[init_leader]}/admin/fault", {"action": "crash"})
            wait_store_down(init_leader)
            new_leader, new_term = wait_for_leader(
                min_term=init_term + 1, exclude={init_leader}
            )
            t_elected = time.monotonic()
            downtime_ms = round((t_elected - t_crash) * 1000.0, 2)
            recovery_time_ms = downtime_ms
            print(f"[*] Novo líder {new_leader} (term={new_term}) em {recovery_time_ms}ms", flush=True)

            start_clients(env_vars)
            wait_min_committed(max(5, expected_total // 2))
            print(f"[*] Reintegrando antigo líder {init_leader}...", flush=True)
            t_reint = time.monotonic()
            run_cmd(f"docker compose start {init_leader}")
            t_up = wait_store_up_and_caught_up(init_leader, new_leader)
            reintegration_catchup_ms = round((t_up - t_reint) * 1000.0, 2)
            wait_clients_finished(expected_total)
            final_leader, final_term = wait_for_leader()

        elif scenario in (
            "f2_m2_before_append",
            "f2_m2_before_reply",
            "f2_m3_replication_conflict",
            "f2_m3_replication_partial",
        ):
            hook_cfg = {
                "f2_m2_before_append": {
                    "action": "set_hook",
                    "hook": "after_receive_before_append",
                    "mode": "crash",
                    "trigger_after": 1,
                },
                "f2_m2_before_reply": {
                    "action": "set_hook",
                    "hook": "after_commit_before_reply",
                    "mode": "crash",
                    "trigger_after": 1,
                },
                "f2_m3_replication_conflict": {
                    "action": "set_hook",
                    "hook": "during_replication",
                    "mode": "crash",
                    "replicate_to_n": 0,
                    "trigger_after": 1,
                },
                "f2_m3_replication_partial": {
                    "action": "set_hook",
                    "hook": "during_replication",
                    "mode": "crash",
                    "replicate_to_n": 1,
                    "trigger_after": 1,
                },
            }[scenario]

            start_clients(env_vars)
            wait_min_committed(5)
            cur_leader, cur_term = wait_for_leader()
            print(f"[*] Armando hook {hook_cfg} em {cur_leader} (term={cur_term})...", flush=True)
            code_h, resp_h = post_json(f"{STORE_URLS[cur_leader]}/admin/fault", hook_cfg)
            if code_h != 200:
                raise RuntimeError(f"Falha ao armar hook: {code_h} {resp_h}")

            t_down = wait_store_down(cur_leader, timeout=30.0)
            new_leader, new_term = wait_for_leader(
                min_term=cur_term + 1, exclude={cur_leader}
            )
            t_elected = time.monotonic()
            downtime_ms = round((t_elected - t_down) * 1000.0, 2)
            recovery_time_ms = downtime_ms
            print(f"[*] Hook disparou! Novo líder {new_leader} (term={new_term}) em {recovery_time_ms}ms", flush=True)

            # Deixa o novo líder processar alguns pedidos antes de reintegrar o antigo
            wait_min_committed(min(expected_total - 5, 18))
            print(f"[*] Reintegrando antigo líder {cur_leader}...", flush=True)
            t_reint = time.monotonic()
            run_cmd(f"docker compose start {cur_leader}")
            t_up = wait_store_up_and_caught_up(cur_leader, new_leader)
            reintegration_catchup_ms = round((t_up - t_reint) * 1000.0, 2)

            wait_clients_finished(expected_total)
            final_leader, final_term = wait_for_leader()

        elif scenario == "f2_quorum_loss":
            start_clients(env_vars)
            wait_min_committed(10)
            cur_leader, cur_term = wait_for_leader()
            followers = get_followers(exclude={cur_leader})
            victim_follower = followers[0]

            print(
                f"[*] Perda de quórum: derrubando {victim_follower} e líder {cur_leader}...",
                flush=True,
            )
            t_loss = time.monotonic()
            post_json(f"{STORE_URLS[victim_follower]}/admin/fault", {"action": "crash"})
            post_json(f"{STORE_URLS[cur_leader]}/admin/fault", {"action": "crash"})
            wait_store_down(victim_follower)
            wait_store_down(cur_leader)

            # Mantém cluster sem maioria por 5.0s observando bloqueio seguro
            # (superior a STORE_COMMIT_TIMEOUT_S=4.0s para forçar UNKNOWN nos clientes)
            time.sleep(5.0)
            # Confirma que não há líder eleito com apenas 1/3 vivo
            if get_cluster_leaders(exclude={victim_follower, cur_leader}):
                raise RuntimeError("Violação: houve líder eleito sem quórum!")

            print(f"[*] Restaurando quórum via {victim_follower}...", flush=True)
            t_reint = time.monotonic()
            run_cmd(f"docker compose start {victim_follower}")
            new_leader, new_term = wait_for_leader(min_term=cur_term + 1)
            t_restored = time.monotonic()
            downtime_ms = round((t_restored - t_loss) * 1000.0, 2)
            recovery_time_ms = round((t_restored - t_reint) * 1000.0, 2)

            print(f"[*] Reintegrando 3ª réplica ({cur_leader})...", flush=True)
            run_cmd(f"docker compose start {cur_leader}")
            t_up = wait_store_up_and_caught_up(cur_leader, new_leader)
            reintegration_catchup_ms = round((t_up - t_reint) * 1000.0, 2)

            wait_clients_finished(expected_total)
            final_leader, final_term = wait_for_leader()

        else:
            raise ValueError(f"Cenário desconhecido: {scenario}")

        wall_time = round(time.monotonic() - wall_start, 2)
        ver = tp3_verifier.collect_and_verify(
            OBSERVER_URL,
            list(STORE_URLS.values()),
            wait_converge_s=5.0,
            require_convergence=True,
        )
        save_selected_logs(scenario, rep_idx, ver)

        res = {
            "experiment": scenario,
            "family": "F2",
            "repetition": rep_idx,
            "seed": seed,
            "num_requests": expected_total,
            "wall_time_s": wall_time,
            "downtime_ms": downtime_ms,
            "recovery_time_ms": recovery_time_ms,
            "reintegration_catchup_ms": reintegration_catchup_ms,
            "initial_leader": init_leader,
            "initial_term": init_term,
            "final_leader": final_leader,
            "final_term": final_term,
            "verifier": ver,
        }
        cc = ver["classification_counts"]
        cs = ver["client_summary"]
        sm = ver["store_metrics"]
        print(
            f"[OK] {scenario} rep={rep_idx}: passed={ver['passed']} | R={ver['r_counter']} "
            f"| 1x={cc['applied_once']} dup={cc['applied_multiple']} lost={ver['lost_confirmed_count']} "
            f"| p50={cs['latency_p50_ms']}ms p95={cs['latency_p95_ms']}ms "
            f"| retries={cs['total_retries']} dedup={sm['dedup_hits']} "
            f"| conflicts_res={sm['log_conflicts_resolved']} | conv={ver['replicas_converged']}",
            flush=True,
        )
        return res

    finally:
        run_cmd("docker compose down -v --remove-orphans", check=False)


def export_results(all_results: list[dict], json_path: str, csv_path: str) -> None:
    for p in (json_path, csv_path):
        parent = os.path.dirname(p)
        if parent:
            os.makedirs(parent, exist_ok=True)

    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(all_results, f, indent=2, ensure_ascii=False)

    fields = [
        "experiment",
        "family",
        "repetition",
        "seed",
        "num_requests",
        "wall_time_s",
        "downtime_ms",
        "recovery_time_ms",
        "reintegration_catchup_ms",
        "initial_term",
        "final_term",
        "r_counter",
        "committed",
        "applied_once",
        "applied_multiple",
        "not_applied",
        "unknown",
        "lost_confirmed_count",
        "overlap_events",
        "replicas_converged",
        "latency_p50_ms",
        "latency_p95_ms",
        "total_retries",
        "dedup_hits",
        "fencing_rejections",
        "log_conflicts_resolved",
        "passed",
    ]
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for r in all_results:
            ver = r["verifier"]
            cc = ver["classification_counts"]
            cs = ver["client_summary"]
            sm = ver["store_metrics"]
            sv = ver["sync_verification"]
            writer.writerow(
                {
                    "experiment": r["experiment"],
                    "family": r["family"],
                    "repetition": r["repetition"],
                    "seed": r["seed"],
                    "num_requests": r["num_requests"],
                    "wall_time_s": r["wall_time_s"],
                    "downtime_ms": r["downtime_ms"],
                    "recovery_time_ms": r["recovery_time_ms"],
                    "reintegration_catchup_ms": r["reintegration_catchup_ms"],
                    "initial_term": r["initial_term"],
                    "final_term": r["final_term"],
                    "r_counter": ver["r_counter"],
                    "committed": cs["committed"],
                    "applied_once": cc["applied_once"],
                    "applied_multiple": cc["applied_multiple"],
                    "not_applied": cc["not_applied"],
                    "unknown": cc["unknown"],
                    "lost_confirmed_count": ver["lost_confirmed_count"],
                    "overlap_events": sv["overlap_events"],
                    "replicas_converged": ver["replicas_converged"],
                    "latency_p50_ms": cs["latency_p50_ms"],
                    "latency_p95_ms": cs["latency_p95_ms"],
                    "total_retries": cs["total_retries"],
                    "dedup_hits": sm["dedup_hits"],
                    "fencing_rejections": sm["fencing_rejections"],
                    "log_conflicts_resolved": sm["log_conflicts_resolved"],
                    "passed": ver["passed"],
                }
            )
    print(f"[+] Exportado JSON: {json_path} e CSV: {csv_path}", flush=True)


ALL_SCENARIOS = [
    "baseline_no_fault",
    "f2_m1_follower_idle",
    "f2_m1_leader_idle",
    "f2_m2_before_append",
    "f2_m2_before_reply",
    "f2_m3_replication_conflict",
    "f2_m3_replication_partial",
    "f2_quorum_loss",
    "f1_fencing_validation",
]


def main():
    parser = argparse.ArgumentParser(description="Automação de experimentos TP3 (Raft Store + Sync)")
    parser.add_argument("--mode", choices=["local"], default="local")
    parser.add_argument(
        "--scenarios",
        nargs="+",
        choices=ALL_SCENARIOS + ["all"],
        default=["all"],
    )
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--requests", type=int, default=10)
    parser.add_argument("--client-min", type=float, default=0.15)
    parser.add_argument("--client-max", type=float, default=0.5)
    parser.add_argument("--json-out", default="results/metrics_tp3_local.json")
    parser.add_argument("--csv-out", default="results/metrics_tp3_local.csv")
    args = parser.parse_args()

    scenarios = ALL_SCENARIOS if "all" in args.scenarios else args.scenarios
    results = []

    for sc in scenarios:
        reps = 1 if sc == "f1_fencing_validation" else args.repetitions
        for rep_idx in range(1, reps + 1):
            res = run_single_experiment(
                scenario=sc,
                rep_idx=rep_idx,
                num_requests=args.requests,
                client_min=args.client_min,
                client_max=args.client_max,
            )
            results.append(res)
            export_results(results, args.json_out, args.csv_out)


if __name__ == "__main__":
    main()
