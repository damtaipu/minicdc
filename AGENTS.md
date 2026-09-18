# AGENTS.md

## Objetivo do projeto

Este projeto implementa um **Mini CDC (Change Data Capture)** em Go.

O serviço deve:

* Rodar como processo nativo, fora de Docker.
* Conectar-se ao MySQL via protocolo de replicação.
* Ler alterações diretamente do binlog.
* Não realizar polling com `SELECT` para detectar mudanças.
* Monitorar uma ou várias tabelas configuráveis.
* Filtrar eventos por operação, tabela e condições de campos.
* Publicar eventos correspondentes no RabbitMQ.
* Persistir checkpoint da posição do binlog.
* Expor endpoints HTTP de health check e métricas operacionais.
* Permanecer pequeno, simples e com poucas dependências.

---

## Princípios obrigatórios

1. **Não transformar o projeto em um Debezium completo.**

O objetivo é manter uma solução pequena e específica.

Evite adicionar:

* Kafka.
* Kafka Connect.
* Redis.
* Bancos auxiliares.
* Frameworks pesados.
* Sistemas complexos de plugins.
* Dependências sem necessidade real.

2. **Não consultar as tabelas para detectar alterações.**

O fluxo correto é:

```text
MySQL
  ↓
binlog
  ↓
Mini CDC
  ↓
RabbitMQ
```

Nunca implementar:

```text
loop
  ↓
SELECT WHERE status = ...
```

para descobrir eventos.

3. **Uma única conexão de leitura do binlog deve atender múltiplas tabelas.**

Não criar uma conexão de replicação por watcher.

O fluxo esperado é:

```text
Binlog Reader
      ↓
Event Router
      ↓
Watcher Registry
      ↓
RabbitMQ
```

4. **Configuração deve determinar as tabelas monitoradas.**

Adicionar uma nova tabela não deve exigir alteração no core do CDC.

Exemplo:

```yaml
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

---

# Stack

Utilizar:

```text
Go
MySQL 8.4+
RabbitMQ
YAML
HTTP standard library
```

Preferir a standard library do Go sempre que possível.

Dependências externas devem existir apenas quando realmente necessárias.

---

# MySQL

O CDC trabalha através do protocolo de replicação do MySQL.

O ambiente esperado possui:

```text
server-id
log-bin
binlog-format=ROW
binlog-row-image=FULL
binlog-row-metadata=FULL
```

Configuração de referência:

```yaml
command:
  - --server-id=1
  - --log-bin=mysql-bin
  - --binlog-format=ROW
  - --binlog-row-image=FULL
  - --binlog-row-metadata=FULL
  - --binlog-expire-logs-seconds=604800
```

O CDC deve utilizar um `server-id` diferente do servidor MySQL.

Exemplo:

```text
MySQL server-id = 1

Mini CDC server-id = 1001
```

---

# Binlog

O reader deve tratar principalmente:

```text
TABLE_MAP_EVENT
WRITE_ROWS_EVENT
UPDATE_ROWS_EVENT
DELETE_ROWS_EVENT
ROTATE_EVENT
```

O projeto deve preservar corretamente:

```text
database
table
operation
binlog file
binlog position
row index
before
after
```

Para UPDATE:

```text
before
after
```

devem permanecer disponíveis para permitir detectar mudanças reais de valores.

---

# changedFields

Quando um watcher possuir:

```yaml
changedFields:
  - status
```

o evento somente deverá ser considerado quando o valor do campo tiver realmente mudado.

Exemplo:

```text
ANTES:
status = PENDING

DEPOIS:
status = PENDING
updated_at = alterado
```

Neste caso, não publicar.

Exemplo válido:

```text
ANTES:
status = CREATED

DEPOIS:
status = PENDING
```

Neste caso, continuar a avaliação das conditions.

---

# Conditions

Inicialmente manter condições simples.

Formato:

```yaml
conditions:
  - field: status
    equals: PENDING
```

Todas as condições configuradas devem ser verdadeiras.

Não implementar um motor complexo de expressões sem uma necessidade concreta.

Caso no futuro sejam necessários operadores adicionais, preferir evolução incremental, por exemplo:

```text
equals
notEquals
in
notIn
exists
```

Não implementar todos antecipadamente.

---

# Watcher Registry

Os watchers devem ser indexados por:

```text
database.table
```

Exemplo:

```text
default_db.purchase_intention
```

Preferir uma estrutura equivalente a:

```go
map[string][]Watcher
```

para localizar rapidamente os watchers de uma tabela.

Não percorrer todos os watchers para cada evento caso isso possa ser evitado.

---

# RabbitMQ

Utilizar AMQP.

A publicação deve utilizar Publisher Confirms.

Fluxo esperado:

```text
evento do binlog
      ↓
matcher
      ↓
publish RabbitMQ
      ↓
publisher confirm
      ↓
checkpoint
```

Nunca avançar o checkpoint antes da confirmação necessária das publicações correspondentes ao evento.

---

# Garantia de entrega

O serviço trabalha com:

```text
at-least-once delivery
```

Não tentar implementar exactly-once distribuído.

Eventos eventualmente podem ser publicados novamente após falhas.

Por isso cada evento deve possuir um identificador determinístico.

Exemplo conceitual:

```text
eventId =
watcher
+
binlog file
+
binlog position
+
row index
```

O consumidor é responsável por utilizar esse ID caso precise de idempotência.

---

# Evento padrão

Preferir um envelope semelhante a:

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

Evitar formatos específicos de uma única tabela no core.

O core deve permanecer genérico.

---

# Checkpoint

O CDC deve persistir a última posição processada com segurança.

Exemplo:

```json
{
  "file": "mysql-bin.000004",
  "pos": 9281
}
```

O checkpoint deve permitir:

```text
processo cai
    ↓
processo reinicia
    ↓
retoma do último checkpoint
```

Na primeira execução, caso não exista checkpoint, o CDC deve começar do ponto atual do binlog, salvo configuração explícita diferente.

Não realizar snapshot automático das tabelas.

---

# Ordem e consistência

O reader do binlog deve preservar a ordem recebida do MySQL.

Não introduzir paralelismo de maneira que possa:

* reordenar eventos;
* avançar checkpoint prematuramente;
* perder eventos;
* confirmar eventos futuros antes de eventos anteriores sem controle.

O paralelismo deve ser introduzido apenas quando necessário e com impacto de ordenação claramente definido.

Para o MVP, simplicidade e correção são mais importantes que throughput máximo.

---

# Reconexão

O serviço deve tentar recuperar automaticamente conexões perdidas.

Considerar falhas em:

```text
MySQL
RabbitMQ
binlog stream
```

Utilizar retry com backoff razoável.

Evitar loops agressivos como:

```text
retry a cada 1 ms
```

Preferir backoff limitado.

Exemplo conceitual:

```text
1s
2s
5s
10s
30s
```

---

# Health

O CDC deve expor um pequeno servidor HTTP local.

Endpoints:

```text
GET /health
GET /ready
GET /metrics
```

## /health

Indica apenas se o processo está vivo.

Exemplo:

```json
{
  "status": "UP",
  "uptimeSeconds": 120
}
```

## /ready

Indica se o serviço está operacional.

Verificar pelo menos:

```text
mysql
binlog streaming
rabbitmq
```

Exemplo:

```json
{
  "status": "UP",
  "mysql": true,
  "binlogStreaming": true,
  "rabbitmq": true
}
```

Se não estiver operacional, retornar HTTP 503.

## /metrics

Manter inicialmente JSON simples.

Exemplo:

```json
{
  "eventsReceived": 1000,
  "eventsMatched": 200,
  "eventsPublished": 198,
  "eventsFailed": 2,
  "checkpoint": "mysql-bin.000004:9281"
}
```

Não introduzir Prometheus obrigatoriamente nesta fase.

---

# Logs

Os logs devem ser claros e úteis.

Registrar:

```text
startup
config carregada
conexão MySQL
início do binlog
rotate
reconexões
conexão RabbitMQ
publish failure
checkpoint failure
shutdown
```

Evitar logar cada evento recebido em nível INFO em ambientes de alto volume.

Utilizar níveis apropriados quando necessário.

Nunca imprimir senhas ou connection strings contendo credenciais.

---

# Segurança

Nunca registrar:

```text
MYSQL_PASSWORD
RABBITMQ_PASSWORD
```

Não persistir segredos em checkpoint.

Configurações de desenvolvimento podem usar arquivo YAML, mas segredos devem poder ser fornecidos por variável de ambiente.

---

# Shutdown

Implementar graceful shutdown.

Capturar:

```text
SIGINT
SIGTERM
```

No encerramento:

1. parar recebimento;
2. concluir operação segura em andamento;
3. fechar RabbitMQ;
4. fechar conexão MySQL;
5. encerrar servidor HTTP;
6. sair.

Evitar encerramentos abruptos desnecessários.

---

# Estrutura preferencial

Manter aproximadamente:

```text
mini-cdc/

cmd/
  mini-cdc/
    main.go

internal/
  binlog/
  checkpoint/
  config/
  health/
  rabbit/
  watcher/
```

Criar novos pacotes apenas quando houver responsabilidade clara.

Evitar abstrações desnecessárias.

---

# Estilo Go

Seguir código Go idiomático.

Obrigatório:

```text
gofmt
go vet
go test ./...
```

antes de considerar uma alteração concluída.

Preferir:

```go
if err != nil {
    return err
}
```

a abstrações complexas para tratamento de erros.

Erros devem preservar contexto.

Exemplo:

```go
return fmt.Errorf("connect mysql: %w", err)
```

---

# Testes

Priorizar testes para lógica determinística.

Principalmente:

```text
watcher matching
conditions
changedFields
eventId
config parsing
checkpoint read/write
event routing
```

Não criar testes de integração pesados para tudo.

Quando necessário, separar:

```text
unit tests
integration tests
```

---

# Performance

Não otimizar prematuramente.

Antes de introduzir:

```text
worker pools
sharding
multiple replication connections
complex buffering
```

medir onde existe gargalo real.

A arquitetura inicial deve favorecer:

```text
correção
simplicidade
baixo consumo
fácil manutenção
```

---

# Regra para novas funcionalidades

Antes de adicionar uma funcionalidade, verificar:

1. Ela é realmente necessária para o Mini CDC?
2. Pode ser resolvida por configuração?
3. Adiciona dependência externa?
4. Aumenta a complexidade operacional?
5. Afeta ordenação ou checkpoint?
6. Afeta garantia at-least-once?

Se a funcionalidade aproximar o projeto desnecessariamente de Debezium, Kafka Connect ou uma plataforma CDC completa, não implementá-la sem aprovação explícita.

---

# Não fazer sem aprovação

Não implementar automaticamente:

* Interface web administrativa.
* Kafka.
* Redis.
* Banco interno.
* Cluster.
* Leader election.
* Exactly-once distribuído.
* Schema Registry.
* Snapshot completo das tabelas.
* CDC para PostgreSQL, SQL Server ou Oracle.
* DSL complexa de filtros.
* Hot reload complexo.
* Sistema de plugins.
* Kubernetes.
* Dockerização obrigatória do CDC.

O Mini CDC deve continuar sendo um executável nativo pequeno.

---

# Filosofia do projeto

O projeto existe para resolver:

```text
"Quando determinada mudança ocorrer
em uma tabela MySQL,
publique um evento no RabbitMQ."
```

Da forma mais simples possível:

```text
MySQL binlog
      ↓
Mini CDC
      ↓
RabbitMQ
```

Sempre privilegiar essa simplicidade.
