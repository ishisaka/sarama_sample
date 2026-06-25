// SyncProducer のサンプルです。
// メッセージを送信し、Kafkaからの確認（ack）を受け取るまでブロックします。
// 確実性重視の用途に適しています。
package main

import (
	"fmt"
	"log"

	"github.com/IBM/sarama"

	"sarama_sample/internal/config"
)

func main() {
	cfg := config.NewSaramaConfig()

	// SyncProducer を使う場合は以下の2つが必須
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true

	// 信頼性重視の設定（全レプリカのackを待つ）
	cfg.Producer.RequiredAcks = sarama.WaitForAll

	// 冪等性を有効にする（重複送信を防ぐ）
	cfg.Producer.Idempotent = true
	cfg.Net.MaxOpenRequests = 1 // Idempotent有効時は1にする必要がある

	producer, err := sarama.NewSyncProducer(config.Brokers, cfg)
	if err != nil {
		log.Fatalf("SyncProducerの作成に失敗しました: %v", err)
	}
	defer func() {
		if err := producer.Close(); err != nil {
			log.Printf("Producerのクローズに失敗しました: %v", err)
		}
	}()

	// メッセージを10件送信する
	for i := range 10 {
		msg := &sarama.ProducerMessage{
			Topic: config.Topic,
			Key:   sarama.StringEncoder(fmt.Sprintf("key-%d", i)),
			Value: sarama.StringEncoder(fmt.Sprintf("hello sarama %d", i)),
		}

		partition, offset, err := producer.SendMessage(msg)
		if err != nil {
			log.Printf("メッセージの送信に失敗しました: %v", err)
			continue
		}
		fmt.Printf("送信完了: partition=%d, offset=%d, value=%s\n", partition, offset, msg.Value)
	}
}
