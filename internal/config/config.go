package config

import (
	"log"

	"github.com/IBM/sarama"
)

// Brokers はKafkaブローカーのアドレス一覧です。
// Docker Compose外（ホストマシン）から実行する場合は localhost:9092 を使います。
var Brokers = []string{"localhost:9092"}

const (
	Topic   = "my-topic"
	GroupID = "my-group"
)

// NewSaramaConfig は共通のSarama設定を返します。
func NewSaramaConfig() *sarama.Config {
	cfg := sarama.NewConfig()

	// Kafkaのバージョン指定（使用しているKafkaに合わせてください）
	cfg.Version = sarama.V3_3_2_0

	// ログを標準出力に出す
	sarama.Logger = log.New(log.Writer(), "[sarama] ", log.LstdFlags)

	return cfg
}
