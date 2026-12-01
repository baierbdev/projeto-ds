# Relatório Técnico de Implementação — MiniGrid

## 1. Camada de Middleware, Interface e Transparências

O **MiniGrid** implementa uma camada de middleware explícita ([pkg/middleware](file:///home/baier/Workspace/projeto-ds/pkg/middleware/client.go)) posicionada entre a aplicação cliente ([cmd/client](file:///home/baier/Workspace/projeto-ds/cmd/client/main.go)) e a camada de transporte TCP (via HTTP/2 do gRPC e AMQP do RabbitMQ).

### 1.1 Interface Uniforme Exposta ao Cliente
A struct `middleware.Client` oferece uma API única que abstrai detalhes de rede, distribuição e execução:
- `SubmitTask(ctx, SubmitRequest)`: submissão não-bloqueante que retorna imediatamente o `task_id`.
- `SubmitTaskAsync(ctx, SubmitRequest)`: submete a tarefa e retorna `(taskID, <-chan model.TaskEvent, error)` para recebimento assíncrono de notificações de estado e conclusão.
- `GetTaskStatus(ctx, taskID)`: consulta estado atual e último checkpoint persistido.
- `GetTaskResult(ctx, taskID)`: obtém os bytes de saída, resumo de execução e contagem de migrações.
- `SubscribeEvents(ctx, taskIDFilter)`: assinatura Pub/Sub para acompanhamento de múltiplos clientes e painéis.

### 1.2 Tipos de Transparência Oferecidos
1. **Transparência de Acesso**: tarefas portáveis (Python VM), tarefas Java (JVM) e serviços legados de linha de comando (`gzip`, `gunzip`, `sha256sum`, `wc`) são submetidos e consultados exatamente pela mesma interface gRPC/middleware.
2. **Transparência de Localização**: o cliente não conhece o IP, porta ou quantidade de nós trabalhadores. Os workers registram-se dinamicamente no `etcd` e consomem filas do RabbitMQ, enquanto o cliente dialoga apenas com o middleware.
3. **Transparência de Migração**: caso um worker sofra sobrecarga ou desligamento durante uma tarefa, ela é retomada em outro nó a partir do último checkpoint sem alteração do `task_id` nem intervenção do cliente.
4. **Transparência de Falhas**:
   - No lado cliente, `middleware.Client` aceita múltiplos endpoints de coordenadores (`withFailover`) e rotaciona automaticamente diante de falhas (`Unavailable`, `DeadlineExceeded`, `FailedPrecondition`).
   - No lado servidor, réplicas standby encaminham chamadas mutáveis (`forwardToLeader`) ao líder eleito no `etcd`, e o líder detecta expiração de lease de workers mortos para re-enfileirar tarefas órfãs.

### 1.3 Interceptadores e Wrapper Legado
- **Interceptadores** ([pkg/middleware/interceptor.go](file:///home/baier/Workspace/projeto-ds/pkg/middleware/interceptor.go)):
  - `UnaryClientInterceptor` e `StreamClientInterceptor` injetam o cabeçalho de origem (`x-minigrid-origin`) no contexto gRPC e medem a latência percebida no cliente.
  - `UnaryServerInterceptor` e `StreamServerInterceptor` capturam todas as chamadas RPC no coordenador, extraindo a origem (`x-minigrid-origin` + IP/porta do peer via `peer.FromContext`) e o tempo de resposta em microssegundos (`DurationUs`), registrando-os em buffer circular (`AuditStore`) e log estruturado.
- **Wrapper para Programa Legado** ([pkg/middleware/legacy_wrapper.go](file:///home/baier/Workspace/projeto-ds/pkg/middleware/legacy_wrapper.go)):
  - `LegacyCLIWrapper` encapsula utilitários legados POSIX/GNU (`gzip`, `gunzip`, `sha256sum`, `wc`) validados por allowlist, canalizando `input_data` via `stdin` e capturando `stdout` via `exec.CommandContext` (sem invocar shell intermediário). O `LegacyExecutor` integra o wrapper ao ciclo padrão de execução de workers.

---

## 2. Comunicação entre Cliente e Coordenador (RPC)

- **Tecnologia escolhida**: **gRPC sobre HTTP/2 (TCP)** com contratos definidos em **Protocol Buffers v3** ([proto/minigrid.proto](file:///home/baier/Workspace/projeto-ds/proto/minigrid.proto)).
- **Motivo da escolha**: contrato fortemente tipado (`MiniGridService`), geração automática de stubs Go cliente/servidor (`protoc-gen-go` e `protoc-gen-go-grpc`), suporte nativo a interceptadores e suporte nativo a *server streaming* (`WatchTask` e `SubscribeAllEvents`) sobre uma única conexão TCP multiplexada.
- **Empacotamento dos parâmetros (Marshalling)**: o Protobuf serializa cada mensagem (`SubmitTaskRequest`, `TaskEvent`, etc.) em formato binário compacto *tag-length-value* (TLV) com codificação *varint* para inteiros e enums e *length-delimited* para strings e arrays de bytes (`input_data`, `output_data`), reduzindo overhead em comparação a JSON/XML.
- **Operação Assíncrona**: `SubmitTask` persiste a tarefa, publica na fila durável e retorna `task_id` imediatamente. O cliente acompanha o progresso via `WatchTask(task_id)` (stream gRPC conectado ao Pub/Sub do RabbitMQ), sendo notificado em tempo real quando o resultado fica pronto.

---

## 3. Comunicação Orientada a Mensagens e Classificação dos Fluxos

- **Tecnologia escolhida**: **RabbitMQ (AMQP 0-9-1)** via `github.com/rabbitmq/amqp091-go` ([pkg/broker/rabbitmq.go](file:///home/baier/Workspace/projeto-ds/pkg/broker/rabbitmq.go)).
- **Filas Persistentes**:
  - Filas declaradas com `durable: true`: `minigrid.tasks.portable`, `minigrid.tasks.jvm`, `minigrid.tasks.legacy` e filas de dica `minigrid.tasks.hint.<arch|virt>`.
  - Mensagens publicadas com `DeliveryMode: amqp.Persistent` (valor 2) e consumidas com `Qos(1, 0, false)` e `ack` manual — garantindo desacoplamento temporal (tarefas submetidas antes de um worker subir permanecem na fila até o registro do worker).
- **Publicação e Assinatura (Pub/Sub)**:
  - Exchange do tipo `topic` durável `minigrid.events` com *routing key* `task.status.<task_id>`.
  - Publica eventos para todas as transições: `RECEIVED`, `QUEUED`, `RUNNING`, `CHECKPOINTED`, `MIGRATED`, `COMPLETED` e `FAILED`.
  - Múltiplos assinantes (`WatchTask` de clientes e o painel [cmd/monitor](file:///home/baier/Workspace/projeto-ds/cmd/monitor/main.go)) criam filas exclusivas temporárias ligadas a `task.status.#` ou `task.status.<task_id>`.

### Classificação dos Fluxos de Comunicação

| Fluxo de Comunicação | Protocolo / Mecanismo | Sincronismo | Persistência | Granularidade |
| :--- | :--- | :--- | :--- | :--- |
| Cliente -> Coordenador (`SubmitTask`, `GetTaskStatus`, `GetTaskResult`) | gRPC Unary sobre HTTP/2 (TCP) | Síncrona (chamada RPC de pedido/resposta; submissão semântica assíncrona) | Transiente (em trânsito na conexão TCP; estado salvo no etcd) | Discreta (mensagem única) |
| Coordenador -> Cliente (`WatchTask`, `SubscribeAllEvents`) | gRPC Server Streaming sobre HTTP/2 (TCP) | Assíncrona (notificação orientada a eventos) | Transiente no stream RPC (apoiada por Pub/Sub) | Fluxo (*stream* contínuo de eventos) |
| Coordenador -> RabbitMQ -> Worker (Distribuição de Tarefas) | AMQP 0-9-1 (`minigrid.tasks.*`) | Assíncrona (desacoplada no tempo) | Persistente (`durable: true`, `DeliveryMode: Persistent`) | Discreta (uma mensagem por tarefa) |
| Worker / Coordenador -> RabbitMQ -> Assinantes (Mudanças de Estado) | AMQP Topic Exchange (`minigrid.events`) | Assíncrona (Pub/Sub) | Persistente na exchange/publicação; filas de assinantes transientes enquanto conectados | Fluxo de eventos discretos contínuos |
| Worker / Coordenador <-> etcd (Registro, Leases, Eleição, Checkpoints) | gRPC / Raft (etcd v3) | Síncrona (escritas/transações) e Assíncrona (`Watch`/KeepAlive) | Persistente com expiração por Lease TTL (workers/eleição) e durável (tarefas/checkpoints) | Discreta e Fluxo (Watch) |

---

## 4. Virtualização e Heterogeneidade

O sistema combina **dois níveis distintos de virtualização** e **heterogeneidade de arquitetura de processador**:

1. **Virtualização em Nível de Sistema Operacional — Contêineres Docker** ([deploy/Dockerfile.worker](file:///home/baier/Workspace/projeto-ds/deploy/Dockerfile.worker), [docker-compose.yml](file:///home/baier/Workspace/projeto-ds/docker-compose.yml)):
   - **`worker-amd64`**: contêiner `linux/amd64` com limites explícitos (`cpus: 0.50`, `mem_limit: 256m`).
   - **`worker-arm64`**: contêiner `linux/arm64` com limites explícitos (`cpus: 0.50`, `mem_limit: 256m`), demonstrando execução em arquitetura de processador distinta (ARM64 emulado sobre host x86_64 via QEMU user-mode + `binfmt_misc`).
   - **Interface imitada**: os contêineres compartilham o kernel do hospedeiro isolados via **chamadas de sistema Linux** controladas por *namespaces* (PID, NET, MNT, UTS, IPC), *cgroups* (CPU/memória) e sistema de arquivos em camadas (OverlayFS). No nó `worker-arm64`, o QEMU user-mode traduz o **conjunto de instruções (ISA) AArch64** para x86_64 antes de repassar as chamadas de sistema ao kernel.

2. **Máquina Virtual de Processo — JVM + Python3 VM no Hospedeiro** ([scripts/start-vm-worker.sh](file:///home/baier/Workspace/projeto-ds/scripts/start-vm-worker.sh), [pkg/executor/jvm_vm.go](file:///home/baier/Workspace/projeto-ds/pkg/executor/jvm_vm.go)):
   - **`worker-vm-host`**: executado fora do Docker diretamente no host (`--virt-type process-vm --vm-runtime jvm+python3-vm`), compilando código Java móvel com `javac` e executando-o em uma **JVM isolada** (`java -Xmx256m -XX:+UseSerialGC`) em diretório sandbox temporário por tarefa.
   - **Interface imitada**: a JVM emula uma **ISA virtual de pilha (Java Bytecode)** e **chamadas de biblioteca/runtime** (JNI/API padrão Java) sobre o processo do SO, fornecendo segurança de memória gerenciada e isolamento por processo sem virtualizar hardware completo.

### Comparação de Custo de Inicialização e Isolamento

| Critério | Contêiner Docker (`amd64` nativo) | Contêiner Docker (`arm64` emulado) | Máquina Virtual de Processo (`JVM`) |
| :--- | :--- | :--- | :--- |
| **Interface Virtualizada** | Chamadas de sistema (Linux syscalls via namespaces/cgroups) | ISA AArch64 (QEMU user-mode) + chamadas de sistema | Bytecode JVM + API/chamadas de biblioteca |
| **Custo de Inicialização** | Baixo (~100–500 ms para subir contêiner) | Médio (overhead adicional de tradução binária QEMU) | Baixo por processo (~150–400 ms por execução `javac`+`java`, sem boot de SO) |
| **Isolamento** | Forte em recursos de SO (PID, rede, FS em camadas, cgroups CPU/RAM) | Forte em SO + sandbox de instruções | Médio (isolamento de memória gerenciada/heap `-Xmx256m` e diretório temporário; compartilha rede/FS do host fora do sandbox) |

---

## 5. Mobilidade Fraca, Checkpoint e Migração Heterogênea

- **Mobilidade Fraca** ([pkg/executor/portable_vm.go](file:///home/baier/Workspace/projeto-ds/pkg/executor/portable_vm.go), [pkg/executor/jvm_vm.go](file:///home/baier/Workspace/projeto-ds/pkg/executor/jvm_vm.go)):
  - O cliente envia o código-fonte móvel (`code`) acompanhado dos dados de entrada (`input_data`) e parâmetros (`params`). O worker instancia um diretório sandbox exclusivo, grava o código e a entrada, e executa no ambiente virtual correspondente.
- **Estratégia de Checkpoint**:
  - Durante a execução, o código móvel emite marcadores estruturados `__CHECKPOINT__ {"step": K, "total_steps": N, "state_json": "..."}`.
  - O worker intercepta cada linha no `stdout` e grava imediatamente o `model.Checkpoint` no `etcd` (`/minigrid/checkpoints/<task_id>`), publicando o evento `CHECKPOINTED`.
- **Gatilhos de Migração**:
  1. **Sobrecarga**: via RPC `TriggerMigration` (canal de controle `minigrid.control` no RabbitMQ) ou sinal `SIGUSR1` no processo worker.
  2. **Desligamento gracioso (`SIGTERM`)**: o worker cancela o executor local, salva o estado `MIGRATED`, libera o lock `/minigrid/claims/<task_id>`, re-enfileira a mensagem na fila persistente e confirma o ack antigo.
  3. **Falha abrupta (`SIGKILL` / queda de nó)**: a conexão AMQP cai (re-enfileirando mensagem sem ack) e o lease do worker no `etcd` expira após 6s. O coordenador líder detecta `WorkerDelete` via `WatchWorkers` (e via `reconcileOrphanedTasks`), marca a tarefa como `MIGRATED` e garante o re-enfileiramento.
- **Migração entre Ambientes Heterogêneos e Recursos Reestabelecidos**:
  - Como o checkpoint é armazenado em **JSON independente de arquitetura** (em vez de dump binário de memória/registradores x86_64), uma tarefa iniciada em `worker-amd64` (contêiner x86_64) pode migrar e retomar do passo `K+1` em `worker-arm64` (contêiner ARM64) ou em `worker-vm-host` (Process VM). Para tarefas `PORTABLE`, o campo `TargetHint` é limpo na migração para permitir resgate por qualquer nó sobrevivente.
  - **Recursos locais reestabelecidos no destino**: novo diretório sandbox temporário, recriação dos arquivos `task.py`/`MobileTask.java`, `input.bin`, `params.json` e `checkpoint.json`, além de novos descritores de processo/stdout e novas sessões com `etcd` e RabbitMQ.

---

## 6. Nomeação e Coordenação (`etcd`)

Implementado em [pkg/registry/etcd.go](file:///home/baier/Workspace/projeto-ds/pkg/registry/etcd.go) usando `go.etcd.io/etcd/client/v3` e `concurrency.Election`:

- **Estrutura de Chaves**:
  - `/minigrid/workers/<worker_id>`: registro dinâmico JSON dos trabalhadores (arquitetura, tipo de virtualização, capacidades, carga atual). Nenhum endereço de worker é fixo em configuração.
  - `/minigrid/coordinator/election`: prefixo da eleição distribuída contendo `LeaderInfo` (`coordinator_id`, `grpc_addr`).
  - `/minigrid/tasks/<task_id>`: estado compartilhado das tarefas entre réplicas do coordenador.
  - `/minigrid/checkpoints/<task_id>`: último checkpoint salvo da tarefa.
  - `/minigrid/claims/<task_id>`: lock atômico via transação `Txn` (`Compare(Version == 0)`) vinculado ao lease do worker, impedindo execução duplicada e liberado automaticamente caso o worker morra.
- **Expiração de Sessões (TTL) e Eleição**:
  - Workers utilizam **Lease TTL de 6 segundos** com `KeepAlive` automático (~2s).
  - Réplicas do coordenador (`coord-1`, `coord-2`) utilizam `concurrency.NewSession` com **TTL de 6 segundos** e `concurrency.NewElection(...).Campaign(...)`. Se o líder cair, sua sessão expira em até ~6s e a réplica standby assume automaticamente a liderança (`ELECTED LEADER`), mantendo estado íntegro a partir do `etcd`.

---

## 7. Bibliotecas Técnicas Utilizadas

- **Go 1.26** (SDK padrão: `context`, `os/exec`, `net`, `sync`, `encoding/json`)
- **gRPC & Protocol Buffers**: `google.golang.org/grpc` (v1.85.0), `google.golang.org/protobuf` (v1.36.12)
- **Mensageria AMQP**: `github.com/rabbitmq/amqp091-go` (v1.17.0)
- **Nomeação e Coordenação**: `go.etcd.io/etcd/client/v3` (v3.7.4) e `concurrency`
- **Identificadores Únicos**: `github.com/google/uuid` (v1.6.0)
- **Infraestrutura e Runtimes**: Docker & Docker Compose, etcd v3.5.17, RabbitMQ 3.13 Management, Alpine 3.21, Python 3, OpenJDK (`javac`/`java`), utilitários POSIX (`gzip`, `sha256sum`, `wc`).
