# Sarama Kafka サンプル

`github.com/IBM/sarama` を使ったKafka Producer/ConsumerのGoサンプルです。

## ディレクトリ構成

```
.
├── cmd/
│   ├── producer/        # SyncProducer（同期送信）
│   ├── async_producer/  # AsyncProducer（非同期送信・高スループット）
│   ├── consumer/        # パーティション直接指定のConsumer
│   ├── consumergroup/   # Consumer Group（本番推奨）
│   └── topic/           # トピック作成、一覧、削除
├── internal/
│   └── config/          # 共通設定
├── go.mod
└── README.md
```

## 事前準備

```bash
# Kafkaをローカルで起動する
docker compose up -d

# トピックを作成する
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --create --topic my-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1

# 依存関係を取得する
go mod tidy
```

## 実行方法

### SyncProducer（メッセージ送信）

```bash
go run ./cmd/producer/
```

### AsyncProducer（高スループット送信）

```bash
go run ./cmd/async_producer/
# Ctrl+C で終了
```

### Consumer（パーティション直接指定）

```bash
go run ./cmd/consumer/
# Ctrl+C で終了
```

### Consumer Group（本番推奨）

```bash
go run ./cmd/consumergroup/
# Ctrl+C で終了

# 複数インスタンス起動でパーティションが自動分散される
go run ./cmd/consumergroup/ &
go run ./cmd/consumergroup/ &
go run ./cmd/consumergroup/ &
```

## Producer の使い分け

| 種類 | 特徴 | 用途 |
|---|---|---|
| SyncProducer | 送信確認まで待機（ブロッキング） | 確実性重視・件数が少ない場合 |
| AsyncProducer | チャネル経由で非同期送信 | 高スループット・件数が多い場合 |

## Consumer の使い分け

| 種類 | 特徴 | 用途 |
|---|---|---|
| PartitionConsumer | パーティション・オフセットを直接指定 | 特定位置からの読み取り・デバッグ |
| ConsumerGroup | オフセット管理・負荷分散を自動化 | 本番環境・複数インスタンス運用 |

## 設定変更

`internal/config/config.go` でブローカーアドレスやトピック名を変更できます。

```go
var Brokers = []string{"localhost:9092"}
const Topic = "my-topic"
const GroupID = "my-group-id"
```
