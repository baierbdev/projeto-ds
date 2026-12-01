# MiniGrid — Middleware para Execução Distribuída de Tarefas

O **MiniGrid** é um sistema de computação em grade em Go que implementa uma camada própria de middleware entre a aplicação cliente e a camada de transporte, provendo transparência de acesso, localização, migração e falhas sobre nós trabalhadores heterogêneos e virtualizados.

Documentação complementar:
- [Diagrama de Arquitetura](docs/arquitetura.md)
- [Relatório Técnico de Implementação](docs/RELATORIO.md)

## Estrutura do Repositório

- `proto/minigrid.proto` e `gen/minigridpb/`: contrato gRPC/Protobuf (`MiniGridService`).
- `pkg/middleware/`: camada de middleware (`Client` com failover, `Unary/Stream` interceptors de origem/latência e `LegacyCLIWrapper`).
- `pkg/coordinator/`: coordenadores com eleição automática de líder (`etcd`), recuperação de tarefas órfãs e serviço gRPC.
- `pkg/worker/`: trabalhadores consumidores de filas persistentes, persistência de checkpoints e migração sob sobrecarga/falha.
- `pkg/executor/`: ambientes virtuais de execução (`PortableVMExecutor`, `JVMExecutor`, `LegacyExecutor`).
- `pkg/broker/`: filas duráveis e Pub/Sub (`RabbitMQBroker` + `MemoryBroker`).
- `pkg/registry/`: serviço de nomes, leases TTL, locks atômicos e eleição (`EtcdRegistry` + `MemoryRegistry`).
- `cmd/coordinator`, `cmd/worker`, `cmd/client`, `cmd/monitor`: binários do sistema.
- `deploy/` e `docker-compose.yml`: Dockerfiles e orquestração completa.
- `scripts/`: inicialização do worker em Máquina Virtual de Processo (`start-vm-worker.sh`), geração de protobuf (`gen-proto.sh`) e demonstração (`demo.sh`).

## Pré-requisitos

- **Docker** e **Docker Compose** (com suporte multi-arquitetura / QEMU binfmt para `linux/arm64`)
- **Go 1.26+**
- **JDK (`java` e `javac`)** e **Python 3** no host (para o trabalhador em Máquina Virtual de Processo fora de contêiner)

> Dica caso `linux/arm64` ainda não esteja habilitado no Docker do host:
> ```bash
> docker run --privileged --rm tonistiigi/binfmt --install arm64
> ```

## Execução Rápida

### 1. Subir os componentes conteinerizados
Na raiz do repositório:
```bash
docker compose up --build -d
```
Isso iniciará coordenadamente:
- `etcd` (`:2379`) — serviço de nomes e eleição de líder
- `rabbitmq` (`:5672`, painel `:15672` guest/guest) — filas persistentes e Pub/Sub
- `coordinator-1` (`:50051`) e `coordinator-2` (`:50052`) — réplicas com eleição automática
- `worker-amd64` (`linux/amd64`, limite `0.50 CPU`, `256m RAM`)
- `worker-arm64` (`linux/arm64` emulado, limite `0.50 CPU`, `256m RAM`)
- `monitor` — assinante Pub/Sub exibindo eventos e estado do cluster

Acompanhe o painel em tempo real com:
```bash
docker compose logs -f monitor
```

### 2. Iniciar o trabalhador não-conteinerizado (Máquina Virtual de Processo — JVM)
O sistema funciona normalmente mesmo antes deste trabalhador subir. Quando executado, ele se registra no `etcd` e é absorvido automaticamente:
```bash
chmod +x scripts/start-vm-worker.sh
./scripts/start-vm-worker.sh
```

### 3. Compilar e usar o Cliente CLI
```bash
go build -o bin/minigrid-client ./cmd/client

# Consultar líder eleito, workers registrados (amd64, arm64, process-vm) e logs dos interceptadores
./bin/minigrid-client cluster

# Executar suíte completa (tarefa portável ARM64 + wrapper legado gzip + tarefa JVM)
./bin/minigrid-client demo-suite

# Submeter tarefa portável com checkpoints e notificação assíncrona
./bin/minigrid-client submit-portable --steps 10 --delay-ms 700

# Submeter tarefa Java executada em JVM isolada (-Xmx256m)
./bin/minigrid-client submit-jvm

# Submeter tarefa ao programa legado encapsulado pelo LegacyCLIWrapper
./bin/minigrid-client submit-legacy --cmd gzip --input "Dados para compressão no MiniGrid"
./bin/minigrid-client submit-legacy --cmd sha256sum --input "MiniGrid"
```

### 4. Testar Migração de Tarefa e Eleição de Coordenador

**Migração por sobrecarga ou desligamento de worker:**
```bash
# Terminal 1: submeter tarefa longa
./bin/minigrid-client submit-portable --steps 12 --delay-ms 800 --hint amd64

# Terminal 2 (durante os passos iniciais): simular sobrecarga ou parar worker-amd64
./bin/minigrid-client migrate worker-amd64 "cpu_overload"
# ou:
docker compose stop worker-amd64
```
A tarefa salva o checkpoint no `etcd`, publica `MIGRATED` no RabbitMQ e é retomada por `worker-arm64` ou `worker-vm-host` a partir do último passo salvo.

**Eleição automática de novo coordenador:**
```bash
./bin/minigrid-client cluster          # Veja qual réplica é o líder (coord-1 ou coord-2)
docker compose stop coordinator-1     # Pare o líder atual
sleep 7
./bin/minigrid-client cluster          # Veja o novo líder eleito e failover transparente
```

## Testes Automatizados

Os testes unitários e de integração (cobrindo gRPC, interceptadores, wrapper legado, executor Python VM, executor JVM real, filas persistentes, migração com checkpoint e failover de eleição de líder) executam em memória/processo local sem depender do Docker:
```bash
go test -v -race ./...
```

## Roteiro Sugerido para o Vídeo de Demonstração

Um script auxiliar está disponível em `scripts/demo.sh`. Para gravar o vídeo de entrega, exiba:
1. `docker compose up -d` e logs do `monitor` mostrando registro automático dos workers.
2. Execução de `./scripts/start-vm-worker.sh` e absorção dinâmica do `worker-vm-host` em `./bin/minigrid-client cluster`.
3. Submissão assíncrona via gRPC (`demo-suite`), destacando execução em contêiner `amd64`, contêiner `arm64`, `process-vm` (JVM) e wrapper legado (`gzip`), além dos logs de origem/latência dos interceptadores.
4. Interrupção de `worker-amd64` no meio de uma tarefa portável e retomada automática em outro nó a partir do checkpoint.
5. Queda do coordenador líder (`docker compose stop coordinator-1`) e eleição automática do novo líder com continuidade das chamadas do cliente.
