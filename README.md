# Mini CDC MySQL -> RabbitMQ

Serviço CDC pequeno, nativo e sem Docker, escrito em Go. Ele se conecta ao MySQL usando o protocolo de replicação, lê o **binary log (binlog)**, filtra eventos de tabelas configuradas e publica eventos no RabbitMQ.

Ele **não faz polling SQL na tabela**.

---

## English summary

**minicdc** is a lightweight, native CDC service written in Go. It connects to MySQL using the replication protocol, reads the **binary log (binlog)**, filters events from configured tables, and publishes them to RabbitMQ.

It does **no SQL polling** on your tables.

### Why minicdc?

- **Lightweight:** a single native binary, no Docker, no Kafka, no Debezium.
- **Runs anywhere:** Windows and Linux, as a foreground process or as a service with systemd.
- **Fast setup:** configure it in YAML and run it in minutes.

### Features

- Reads MySQL binlog (ROW format)
- Supports `INSERT`, `UPDATE`, and `DELETE`
- Monitors multiple tables with a single replication connection
- Filters by database, table, and column values
- `changedFields` — avoids republishing an `UPDATE` that didn't change the relevant field
- Publishes to a RabbitMQ exchange with a routing key per watcher
- Optional Publisher Confirms
- Local checkpoint (`binlog-file:position`) with resume after restart
- HTTP health endpoints (`/health`, `/ready`, `/metrics`)
- Replication heartbeat
- Deterministic `eventId` for idempotency, with at-least-once delivery

### How it works

```
App writes to MySQL
        |
        v
MySQL 8.4 (binlog=ON / ROW / metadata=FULL)
        |
        | replication protocol (TCP 3306)
        v
mini-cdc
        |
        | filters by database / table / operation / condition
        v
RabbitMQ
```

### Quick start

```bash
go build -o mini-cdc ./cmd/mini-cdc
./mini-cdc --config ./config.yaml
```

See `config.example.yaml` for a full example.

### Example payload

```json
{
  "eventId": "purchase-intention-pending:mysql-bin.000004:9281:0",
  "eventType": "purchase-intentions.pending",
  "occurredAt": "2026-09-16T18:30:00Z",
  "source": {
    "database": "default_db",
    "table": "purchase_intention",
    "operation": "update",
    "binlogFile": "mysql-bin.000004",
    "binlogPosition": 9281
  },
  "data": {
    "id": 123,
    "status": "PENDING"
  }
}
```

Free and open-source.

---

## Arquitetura

```text
Aplicação grava no MySQL
        |
        v
MySQL 8.4 em Docker
binlog=ON / ROW / metadata=FULL
        |
        | protocolo de replicação TCP 3306
        v
mini-cdc.exe / mini-cdc
        |
        | filtros por database/tabela/operação/condição
        v
RabbitMQ
```

O CDC roda diretamente no Windows ou Linux como um processo nativo.

## Funcionalidades

- leitura do binlog do MySQL;
- suporte a `INSERT`, `UPDATE` e `DELETE`;
- monitoramento de várias tabelas com uma única conexão de replicação;
- filtro por banco e tabela;
- filtro por valores de coluna;
- `changedFields` para evitar publicar novamente um `UPDATE` que não alterou o campo relevante;
- publicação em exchange RabbitMQ com routing key por watcher;
- Publisher Confirms opcionais;
- checkpoint local `binlog-file:position`;
- retomada após reinício;
- health endpoints HTTP;
- heartbeat de replicação;
- evento com `eventId` determinístico por watcher + posição do binlog + índice da linha.

## 1. Requisitos

- MySQL 8.4;
- binlog habilitado;
- RabbitMQ acessível pelo computador onde o CDC roda;
- Go 1.23+ somente para compilar. Depois de compilado, o binário não necessita do Go instalado.

## 2. Configurando o MySQL Docker

Seu compose deve conter:

```yaml
command:
  - --server-id=1
  - --log-bin=mysql-bin
  - --binlog-format=ROW
  - --binlog-row-image=FULL
  - --binlog-row-metadata=FULL
  - --binlog-expire-logs-seconds=604800
```

O parâmetro `binlog-row-metadata=FULL` é importante porque o CDC usa os nomes das colunas presentes no evento de `TABLE_MAP`. Sem ele, o serviço não consegue aplicar regras como `field: status` apenas a partir do binlog.

Um compose completo está em:

```text
mysql-docker-compose.example.yml
```

Recrie o container depois da alteração:

```bash
docker compose down
docker compose up -d
```

Como `./mysql-db:/var/lib/mysql` é persistido, seus dados continuam no volume local.

### Validar a configuração

Execute no MySQL:

```sql
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'binlog_format';
SHOW VARIABLES LIKE 'binlog_row_image';
SHOW VARIABLES LIKE 'binlog_row_metadata';
SHOW BINARY LOGS;
```

Esperado:

```text
log_bin             ON
binlog_format       ROW
binlog_row_image    FULL
binlog_row_metadata FULL
```

## 3. Criar usuário do CDC

Não use `root`.

```sql
CREATE USER IF NOT EXISTS 'cdc_user'@'%'
IDENTIFIED BY 'cdc_password';

GRANT REPLICATION SLAVE, REPLICATION CLIENT
ON *.*
TO 'cdc_user'@'%';

FLUSH PRIVILEGES;
```

O CDC usa `REPLICATION CLIENT` também para descobrir a posição atual do binlog na primeira inicialização.

## 4. Configuração do CDC

Copie:

```text
config.example.yaml
```

para:

```text
config.yaml
```

Exemplo:

```yaml
mysql:
  host: 127.0.0.1
  port: 3306
  user: cdc_user
  password: cdc_password
  serverId: 1001
  flavor: mysql
  heartbeat: 5s

rabbitmq:
  url: amqp://guest:guest@127.0.0.1:5672/
  exchange: app.events
  exchangeType: topic
  durable: true
  publisherConfirm: true

health:
  address: 127.0.0.1:8081

checkpoint:
  file: ./data/mini-cdc.checkpoint.json
  onMissingBinlog: fail

watchers:
  - name: purchase-intention-pending
    database: default_db
    table: purchase_intention
    events:
      - insert
      - update
    changedFields:
      - status
    conditions:
      - field: status
        equals: PENDING
    routingKey: purchase-intentions.pending
    eventType: purchase-intentions.pending
```

### `serverId`

O MySQL está usando:

```text
server-id = 1
```

O CDC deve usar outro ID, por exemplo:

```text
serverId = 1001
```

Não reutilize o mesmo `serverId` em dois leitores de replicação simultâneos.

## 5. Como funciona um watcher

```yaml
- name: purchase-intention-pending
  database: default_db
  table: purchase_intention
  events:
    - insert
    - update
  changedFields:
    - status
  conditions:
    - field: status
      equals: PENDING
  routingKey: purchase-intentions.pending
  eventType: purchase-intentions.pending
```

Significa:

```text
Se evento for INSERT ou UPDATE
        +
Tabela = default_db.purchase_intention
        +
status = PENDING
        +
(em UPDATE) status realmente mudou
        |
        v
publica em app.events
routing key purchase-intentions.pending
```

`changedFields` é opcional. Sem ele, qualquer `UPDATE` em uma linha que continue atendendo às condições poderá gerar outro evento.

## 6. Monitorar outra tabela

Não é necessário criar outro processo CDC.

Adicione outro watcher:

```yaml
- name: payment-approved
  database: default_db
  table: payment
  events:
    - update
  changedFields:
    - status
  conditions:
    - field: status
      equals: APPROVED
  routingKey: payments.approved
  eventType: payments.approved
```

A leitura do binlog continua sendo única.

## 7. Payload publicado

Exemplo:

```json
{
  "eventId": "purchase-intention-pending:mysql-bin.000004:9281:0",
  "eventType": "purchase-intentions.pending",
  "occurredAt": "2026-09-16T18:30:00Z",
  "source": {
    "database": "default_db",
    "table": "purchase_intention",
    "operation": "update",
    "binlogFile": "mysql-bin.000004",
    "binlogPosition": 9281
  },
  "data": {
    "id": 123,
    "status": "PENDING"
  }
}
```

O consumidor deve tratar `eventId` como chave de idempotência. O modelo de entrega é **at-least-once**: em uma falha entre a confirmação do RabbitMQ e a persistência do checkpoint, um evento pode ser publicado novamente após o restart.

## 8. Checkpoint

O serviço salva a última posição processada em:

```text
./data/mini-cdc.checkpoint.json
```

Exemplo:

```json
{
  "file": "mysql-bin.000004",
  "pos": 9281
}
```

Na próxima inicialização ele continua dali.

Se não existir checkpoint, o CDC executa `SHOW BINARY LOG STATUS` e começa da posição **atual**. Portanto, na primeira execução ele observa mudanças novas; não faz snapshot histórico das linhas existentes.

Antes de abrir o stream de replicação, o CDC usa `SHOW BINARY LOGS` para verificar se o arquivo indicado pelo checkpoint ainda existe no MySQL. A política `checkpoint.onMissingBinlog` define o comportamento quando esse arquivo já foi removido:

- `fail` (padrão e recomendado): interrompe a inicialização sem alterar o checkpoint e emite um alerta `ERROR` com o identificador `CHECKPOINT_BINLOG_MISSING`;
- `current`: substitui o checkpoint pela posição atual retornada por `SHOW BINARY LOG STATUS` e inicia o stream. Os eventos do intervalo removido não serão publicados.

Use `current` apenas quando essa perda for conhecida e aceitável. A mudança de posição é registrada em nível `WARN`, incluindo os arquivos e as posições anterior e nova.

Não apague o arquivo de checkpoint em produção sem entender o impacto.

## 9. Compilar

### Windows

```powershell
go mod tidy
go build -o mini-cdc.exe ./cmd/mini-cdc
```

### Linux

```bash
go mod tidy
go build -o mini-cdc ./cmd/mini-cdc
```

### Cross-compile para Windows

```bash
GOOS=windows GOARCH=amd64 go build -o mini-cdc.exe ./cmd/mini-cdc
```

## 10. Rodar em primeiro plano

Windows:

```powershell
.\mini-cdc.exe --config .\config.yaml
```

Linux:

```bash
./mini-cdc --config ./config.yaml
```

Os logs são JSON no stdout.

## 11. Rodar no Windows sem manter terminal aberto

Há um script pronto:

```powershell
.\scripts\start-windows.ps1
```

Ele:

- inicia `mini-cdc.exe` em processo separado;
- salva o PID em `mini-cdc.pid`;
- grava stdout em `logs/mini-cdc.out.log`;
- grava stderr em `logs/mini-cdc.err.log`.

Para parar:

```powershell
.\scripts\stop-windows.ps1
```

Para um servidor Windows definitivo, recomenda-se registrar o binário como Windows Service usando a ferramenta padrão adotada pela sua infraestrutura (por exemplo WinSW/NSSM), mantendo os mesmos argumentos `--config`.

## 12. Rodar no Linux com systemd

Exemplo disponível em:

```text
scripts/mini-cdc.service
```

Depois de adaptar paths/usuário:

```bash
sudo cp scripts/mini-cdc.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now mini-cdc
sudo systemctl status mini-cdc
```

Logs:

```bash
journalctl -u mini-cdc -f
```

## 13. Monitoramento de saúde

O CDC abre por padrão:

```text
127.0.0.1:8081
```

### Processo vivo

```text
GET http://127.0.0.1:8081/health
```

Exemplo:

```json
{
  "status": "UP",
  "uptimeSeconds": 3840
}
```

Esse endpoint confirma que o processo HTTP está vivo.

### Serviço operacional

```text
GET http://127.0.0.1:8081/ready
```

Exemplo saudável:

```json
{
  "status": "UP",
  "mysql": true,
  "binlogStreaming": true,
  "rabbitmq": true
}
```

Se MySQL, stream ou RabbitMQ não estiverem disponíveis, retorna HTTP `503`.

### Métricas simples

```text
GET http://127.0.0.1:8081/metrics
```

Exemplo:

```json
{
  "startedAt": "2026-09-16T18:20:00-03:00",
  "mysqlConnected": true,
  "binlogStreaming": true,
  "rabbitConnected": true,
  "eventsReceived": 1520,
  "eventsMatched": 92,
  "eventsPublished": 92,
  "eventsFailed": 0,
  "checkpoint": "mysql-bin.000004:9281"
}
```

No PowerShell:

```powershell
Invoke-RestMethod http://127.0.0.1:8081/ready
```

No Linux/macOS:

```bash
curl http://127.0.0.1:8081/ready
```

## 14. Heartbeat

`mysql.heartbeat` configura o heartbeat da sessão de replicação:

```yaml
heartbeat: 5s
```

Isso permite diferenciar:

```text
não existem alterações na tabela
```

de:

```text
a conexão de replicação parou
```

`lastHeartbeatAt` é atualizado conforme eventos/heartbeats continuam chegando.

## 15. RabbitMQ

O exchange configurado é declarado automaticamente pelo CDC.

Exemplo:

```yaml
rabbitmq:
  exchange: app.events
  exchangeType: topic
  durable: true
  publisherConfirm: true
```

O CDC não cria filas de consumidor, pois isso pertence à aplicação que recebe os eventos. O consumidor deve criar/bindar sua queue à routing key desejada.

## 16. Falhas e semântica de entrega

O fluxo é:

```text
binlog event
    |
    v
filtro
    |
    v
RabbitMQ publish
    |
    v
Publisher Confirm
    |
    v
salva checkpoint
```

Se o processo cair depois do confirm e antes do checkpoint, o mesmo evento poderá ser republicado. Por isso o consumidor deve ser idempotente.

Esta escolha evita perder eventos.

## 17. Retenção do binlog

No exemplo:

```yaml
--binlog-expire-logs-seconds=604800
```

são 7 dias.

O checkpoint registra o arquivo e a posição do binlog até onde o CDC processou os eventos. Se o CDC permanecer desligado por mais tempo que o período de retenção, o MySQL poderá excluir esse arquivo antes de o serviço voltar. Nesse caso, o checkpoint apontará para um binlog que não existe mais, e o CDC não conseguirá retomar o processamento automaticamente.

Com `onMissingBinlog: fail`, será necessário escolher uma origem antes de recuperar o serviço:

- restaurar os binlogs ausentes, caso exista backup; ou
- criar uma nova base consistente por meio de snapshot e definir um novo checkpoint; ou
- configurar `onMissingBinlog: current` para iniciar na posição atual, aceitando que as alterações ocorridas durante o intervalo não serão publicadas.

O Mini CDC não cria snapshots. Ele somente avança automaticamente o checkpoint quando a política `current` estiver configurada explicitamente; com a política padrão `fail`, o checkpoint original é preservado.

## 18. Segurança

Para produção:

- use usuário MySQL dedicado;
- não use root;
- proteja `config.yaml` porque contém credenciais;
- mantenha `/health` ligado em `127.0.0.1` se não precisar expor remotamente;
- use credenciais RabbitMQ dedicadas;
- considere TLS para MySQL/RabbitMQ se atravessarem rede não confiável.

## 19. Estrutura do projeto

```text
mini-cdc/
├── cmd/
│   └── mini-cdc/
│       └── main.go
├── internal/
│   ├── binlog/
│   │   └── reader.go
│   ├── checkpoint/
│   │   └── store.go
│   ├── config/
│   │   └── config.go
│   ├── health/
│   │   └── state.go
│   ├── rabbit/
│   │   └── publisher.go
│   └── watcher/
│       └── watcher.go
├── scripts/
│   ├── start-windows.ps1
│   ├── stop-windows.ps1
│   └── mini-cdc.service
├── config.example.yaml
├── mysql-docker-compose.example.yml
├── go.mod
└── README.md
```

## 20. Observações do MVP

Este projeto foi deliberadamente mantido pequeno. Ele não tenta substituir todas as funções do Debezium.

Não há neste MVP:

- snapshot inicial de tabelas;
- Kafka Connect;
- schema registry;
- UI administrativa;
- armazenamento distribuído de checkpoint;
- exatamente-uma-vez distribuído;
- transformações complexas;
- descoberta automática de tabelas.

O objetivo é especificamente:

```text
MySQL binlog -> filtro simples -> RabbitMQ
```

com baixo consumo, configuração clara e fácil operação.

## Autor

**Nome:** José Dam  
**LinkedIn:** [linkedin.com/in/jose-dam](https://www.linkedin.com/in/jose-dam/)
