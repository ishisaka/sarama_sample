// AsyncProducer のサンプルです。
// メッセージをチャネル経由で非同期に送信します。
// SyncProducerより高スループットが必要な場合に使います。
package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/IBM/sarama"

	"sarama_sample/internal/config"
)

func main() {
	cfg := config.NewSaramaConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true

	producer, err := sarama.NewAsyncProducer(config.Brokers, cfg)
	if err != nil {
		log.Fatalf("AsyncProducerの作成に失敗しました: %v", err)
	}

	var wg sync.WaitGroup

	// 成功・エラーをそれぞれgoroutineで受け取る（必須）
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range producer.Successes() {
			// 必要に応じてログなどを追加する
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for err := range producer.Errors() {
			log.Printf("送信エラー: %v", err)
		}
	}()

	// メッセージを10件送信する
	for i := range 10 {
		msg := &sarama.ProducerMessage{
			Topic: config.Topic,
			Key:   sarama.StringEncoder(fmt.Sprintf("key-%d", i)),
			Value: sarama.StringEncoder(fmt.Sprintf("async hello %d", i)),
		}
		producer.Input() <- msg
		fmt.Printf("キューに追加: value=async hello %d\n", i)
	}

	// Ctrl+C でグレースフルシャットダウン
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	fmt.Println("シャットダウンします...")
	// AsyncClose はチャネルを閉じて残りのメッセージを処理してから終了する
	producer.AsyncClose()
	wg.Wait()
}
