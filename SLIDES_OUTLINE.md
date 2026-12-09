# Roteiro da Apresentação — BCC362 (TP3)
**Tema:** Replicação e Tolerância a Falhas com Raft (Trilha A — A4) sobre Cluster Sync Naimi–Tréhel  
**Equipe:** Kevin, Mateus e Crescêncio  
**Duração:** 25 minutos (Arquitetura 4 min | Replicação 5 min | Demonstração 8 min | Resultados 3 min | Discussão 5 min)

---

## Estrutura de 13 Slides (Faixa Exigida: 10–15 Slides)

1. **Capa:** Título do TP3, disciplina BCC362 (UFOP), integrantes e opções escolhidas (Sync Naimi–Tréhel + Store Raft A4 + Família F2).
2. **Da Sincronização à Replicação (TP2 → TP3):** Separação explícita de responsabilidades entre Cluster Sync (exclusão mútua + fencing token) e Cluster Store (replicação + persistência + deduplicação). Diagrama completo da arquitetura.
3. **Modelo do Recurso $R$ e Contrato de Confirmação:** Estrutura de $R$ (`counter` + `history` com `request_id`, `term`, `log_index`, `fencing_token`), regra exata de `COMMITTED` (maioria + WAL `fsync` + aplicação) e tratamento de `UNKNOWN`.
4. **Arquitetura Interna do Raft (`store.py`):** Estados (`FOLLOWER`, `CANDIDATE`, `LEADER`), persistência atômica em `meta.json` e `log.jsonl`, eleição com restrição de log atualizado (Seção 5.4.1) e `NOOP` inicial (Seção 5.4.2).
5. **Fluxo de Escrita, Redirecionamento e Leitura:** Descoberta do líder via `307 NOT_LEADER`, replicação paralela por threads dedicadas por seguidor, `ReadIndex` linearizável vs leitura local em seguidores.
6. **Deduplicação Atômica e Fencing Tokens:** Caminho idempotente por `request_id` dentro de `apply_committed()` (por que deduplicar na aplicação de $R$ e não só no cliente) e bloqueio `409 STALE_FENCING_TOKEN`.
7. **Família de Falhas F2 — Os 3 Momentos no Store:**
   - **M1:** Sem operação em andamento (Seguidor `0 ms` downtime vs Líder `~817 ms` eleição).
   - **M2:** Após receber o pedido, antes do WAL (`M2a`, `dedup=0`) vs pós-commit/pré-ACK (`M2b`, resposta perdida + `dedup=1`).
   - **M3:** Durante replicação (`rep=0` -> conflito de log truncado na reintegração vs `rep=1` -> eleição restrita + `NOOP`).
8. **Perda de Quórum e Análise da Família Não Escolhida (F1):** Bloqueio seguro com 1/3 vivo (`f2_quorum_loss`); limitações do Cluster Sync Naimi–Tréhel sob quedas (perda do token / quebra da cadeia `father`) e demonstração de *fencing* em F1.
9. **Instrumentação, Hooks F2 e Verificador Oficial:** Documentação dos hooks `/admin/fault`, temporizadores (`120 ms` heartbeat, `450–900 ms` eleição, `4.0 s` commit, `8.0 s` cliente) e as 4 categorias do `verifier.py`.
10. **Resultados Empíricos — Latência e Recuperação (25 Rodadas):** Tabela resumo e gráficos `01_latencia_p50_p95_cenarios.png` e `02_indisponibilidade_recuperacao.png`.
11. **Resultados Empíricos — Reenvios, Deduplicação e Verificador:** Gráficos `03_reenvios_deduplicacao.png` e `04_classificacao_verificador.png` (`50/50` aplicados 1x, `0` duplicatas, `0` perdas confirmadas, `100%` convergência).
12. **Demonstração ao Vivo (Roteiro Prático):** Checklist do Dashboard Web (`http://localhost:8080`) + terminal.
13. **Síntese e Respostas às Questões do Seminário:** Resumo das garantias do Raft, limitações (sem proteção bizantina e indisponibilidade sem maioria) e conclusões.

---

## Roteiro da Demonstração ao Vivo (8 Minutos)

1. **Minuto 0–2 — Operação Normal & Dashboard:**
   - Abrir `http://localhost:8080` mostrando a árvore Naimi–Tréhel + os 3 nós Raft (`store1`, `store2`, `store3`), com 1 `👑 LEADER` e 2 `🔵 FOLLOWER`.
   - Disparar **Carga Normal (5 nós, 5 reqs)** no Dashboard e observar `R.counter` subindo até `25` com `overlap=0` e `Convergido`.
   - Clicar em **✅ Verificar 4 Classes** mostrando `Aplicado 1x = 25`, `Duplicado = 0`, `Perdas = 0`.
2. **Minuto 2–4 — F2 Momento 1 (Seguidor vs Líder):**
   - Derrubar um seguidor (`💀 Crash storeX`), disparar passos manuais no Sync (`⚡ Nó 2`, `⚡ Nó 4`) provando **0 downtime**, depois clicar em `🔄 Reintegrar` e mostrar o catch-up automático.
   - Clicar em **👑💀 Derrubar Líder** e observar a eleição em `< 1s` para um novo termo e novo líder no painel!
3. **Minuto 4–6 — F2 Momento 2b (Crash Pós-Commit / Pré-ACK) & M3a (Conflito de Log):**
   - Selecionar `M2b: Crash pós-commit / pré-ACK (Dedup)`, clicar em **🪝 Armar Hook** e disparar um acesso (`⚡ Nó 1`). Mostrar o crash, eleição, retry do cliente e aumento de **Dedup Hits** com `R` mantendo integridade. Reintegrar o nó caído.
   - Opcionalmente no terminal, mostrar `results/logs/f2_m3_replication_conflict.log` destacando `[TRUNCATE ] Resolvido conflito...` e `log_conflicts_resolved=1`.
4. **Minuto 6–8 — Fencing F1 & Verificador Final:**
   - Clicar em **🛡️ Testar Fencing F1** mostrando o log `STALE_FENCING_TOKEN` (HTTP 409) e que `R.counter` não foi alterado.
   - Rodar `✅ Verificar 4 Classes` finalizando com **100% de integridade e convergência**.
