# Diagrama de Arquitetura — MiniGrid

Este documento apresenta a arquitetura em camadas, o fluxo de execução de tarefas e a topologia de virtualização heterogênea do sistema **MiniGrid**.

## 1. Visão Geral em Camadas e Fluxo de Tarefas

```mermaid
flowchart TB
    subgraph L1["Camada 1: Aplicação Cliente & Observabilidade"]
        CLI["Aplicação Cliente<br/>(cmd/client)"]
        MON["Painel Monitor Pub/Sub<br/>(cmd/monitor)"]
    end

    subgraph L2["Camada 2: Middleware MiniGrid (pkg/middleware)"]
        SDK["Client SDK Uniforme<br/>SubmitTask, SubmitTaskAsync,<br/>GetTaskStatus, GetTaskResult"]
        CINT["Interceptador Cliente<br/>(Injeta x-minigrid-origin + latência)"]
        SINT["Interceptador Servidor<br/>(Auditoria: origem + tempo de resposta)"]
        WRAP["Legacy CLI Wrapper<br/>(gzip, gunzip, sha256sum, wc)"]
    end

    subgraph L3["Camada 3: Coordenação, Mensageria e Transporte (TCP)"]
        COORD1["Coordenador Réplica 1<br/>gRPC :50051 (Líder/Standby)"]
        COORD2["Coordenador Réplica 2<br/>gRPC :50052 (Líder/Standby)"]
        ETCD[("etcd v3 (:2379)<br/>Serviço de Nomes + Leases (6s)<br/>Eleição de Líder + Checkpoints")]
        RMQ[("RabbitMQ AMQP (:5672)<br/>Filas Persistentes: portable, jvm, legacy<br/>Exchange Pub/Sub: minigrid.events")]
    end

    subgraph L4["Camada 4: Trabalhadores Heterogêneos & Ambientes Virtuais"]
        W_AMD["worker-amd64<br/>Virtualização: Contêiner Docker<br/>Arch: linux/amd64 | Limite: 0.5 CPU, 256MB<br/>Runtime: Python3 VM + Legacy CLI"]
        W_ARM["worker-arm64<br/>Virtualização: Contêiner Docker (QEMU binfmt)<br/>Arch: linux/arm64 | Limite: 0.5 CPU, 256MB<br/>Runtime: Python3 VM + Legacy CLI"]
        W_VM["worker-vm-host (scripts/start-vm-worker.sh)<br/>Virtualização: Máquina Virtual de Processo<br/>Arch: host x86_64/arm64 | Limite: -Xmx256m<br/>Runtime: JVM (Java) + Python3 VM + Legacy CLI"]
    end

    CLI --> SDK --> CINT
    MON --> SDK
    CINT -- "gRPC / HTTP2 over TCP" --> SINT
    SINT --> COORD1
    SINT --> COORD2

    COORD1 <--> |"concurrency.Election & State"| ETCD
    COORD2 <--> |"concurrency.Election & State"| ETCD

    COORD1 -- "Persistente (DeliveryMode=2)" --> RMQ
    COORD2 -- "Persistente (DeliveryMode=2)" --> RMQ

    RMQ -- "Consumo (QoS=1)" --> W_AMD
    RMQ -- "Consumo (QoS=1)" --> W_ARM
    RMQ -- "Consumo (QoS=1)" --> W_VM

    W_AMD -- "Wrapper CLI" --> WRAP
    W_ARM -- "Wrapper CLI" --> WRAP
    W_VM -- "Wrapper CLI" --> WRAP

    W_AMD <-- "Lease 6s + Checkpoints" --> ETCD
    W_ARM <-- "Lease 6s + Checkpoints" --> ETCD
    W_VM <-- "Lease 6s + Checkpoints" --> ETCD

    W_AMD -- "Eventos Pub/Sub" --> RMQ
    W_ARM -- "Eventos Pub/Sub" --> RMQ
    W_VM -- "Eventos Pub/Sub" --> RMQ
    RMQ -. "WatchTask / SubscribeAllEvents" .-> COORD1
```

## 2. Sequência de Submissão Assíncrona e Migração por Checkpoint

```mermaid
sequenceDiagram
    autonumber
    participant C as Cliente (Middleware SDK)
    participant L as Coordenador Líder (gRPC)
    participant E as etcd (Nomes/Checkpoints)
    participant Q as RabbitMQ (Filas + Pub/Sub)
    participant W1 as worker-amd64 (Container)
    participant W2 as worker-arm64 (Container ARM)

    C->>L: SubmitTask(código móvel + entrada)
    Note over C,L: Interceptador registra origem e latência
    L->>E: Salva estado RECEIVED (/minigrid/tasks/id)
    L->>Q: Publica tarefa em fila persistente (minigrid.tasks.portable)
    L->>Q: Publica evento QUEUED (minigrid.events)
    L-->>C: Retorna task_id imediatamente (operação assíncrona)
    C->>L: WatchTask(task_id) [Server Streaming]

    Q->>W1: Entrega tarefa (QoS=1, ack manual)
    W1->>E: ClaimTask atômico (/minigrid/claims/id com lease)
    W1->>Q: Publica RUNNING
    W1->>E: Salva Checkpoint passo 2/6 (/minigrid/checkpoints/id)
    W1->>Q: Publica CHECKPOINTED (2/6)

    Note over W1: Sobrecarga ou Desligamento (SIGTERM / SIGKILL)
    W1->>Q: Publica MIGRATED e re-enfileira (ou etcd detecta lease expirada)

    Q->>W2: Entrega tarefa para nó ARM64
    W2->>E: ClaimTask + Lê Checkpoint (passo 2/6)
    W2->>W2: Recria sandbox local e retoma passo 3/6
    W2->>Q: Publica COMPLETED + resultado final
    Q-->>L: Evento COMPLETED
    L-->>C: Notificação assíncrona no stream WatchTask
```
