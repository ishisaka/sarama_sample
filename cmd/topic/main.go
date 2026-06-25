// ClusterAdmin を使ったトピック管理のサンプルです。
// トピックの作成・削除・一覧取得・詳細確認ができます。
package main

import (
	"fmt"
	"log"

	"github.com/IBM/sarama"

	"sarama_sample/internal/config"
)

func main() {
	cfg := config.NewSaramaConfig()

	// ClusterAdmin を作成する
	admin, err := sarama.NewClusterAdmin(config.Brokers, cfg)
	if err != nil {
		log.Fatalf("ClusterAdminの作成に失敗しました: %v", err)
	}
	defer func() {
		if err := admin.Close(); err != nil {
			log.Printf("ClusterAdminのクローズに失敗しました: %v", err)
		}
	}()

	// --- トピックを作成する ---
	topicName := "admin-created-topic"
	topics1, err := admin.ListTopics()
	if err != nil {
		log.Fatalf("トピック一覧の取得に失敗しました: %v", err)
	}
	if _, ok := topics1[topicName]; ok {
		fmt.Printf("トピック '%s' は既に存在します\n", topicName)
	} else {
		err = admin.CreateTopic(topicName, &sarama.TopicDetail{
			NumPartitions:     3, // パーティション数
			ReplicationFactor: 1, // レプリカ数（本番は3推奨）
			ConfigEntries: map[string]*string{
				// メッセージの保持期間（ミリ秒）: 7日間
				"max.message.bytes": strPtr("1048576"),
				// 最大メッセージサイズ: 1MB
				"retention.ms": strPtr("604800000"),
				// クリーンアップポリシー: delete（期限切れで削除）or compact（キーでコンパクション）
				"cleanup.policy": strPtr("delete"),
			},
		}, false) // false = 既に存在する場合はエラーにする
		if err != nil {
			// トピックが既に存在する場合は警告として扱う
			if err == sarama.ErrTopicAlreadyExists {
				fmt.Printf("トピック '%s' は既に存在します\n", topicName)
			} else {
				log.Fatalf("トピックの作成に失敗しました: %v", err)
			}
		} else {
			fmt.Printf("トピックを作成しました: %s\n", topicName)
		}
	}

	// --- トピック一覧を取得する ---
	fmt.Println("\n--- トピック一覧 ---")
	topics, err := admin.ListTopics()
	if err != nil {
		log.Fatalf("トピック一覧の取得に失敗しました: %v", err)
	}
	for name, detail := range topics {
		fmt.Printf("  topic=%-30s partitions=%d replication=%d\n",
			name,
			detail.NumPartitions,
			detail.ReplicationFactor,
		)
	}

	// --- トピックの詳細（パーティション・オフセット情報）を取得する ---
	fmt.Printf("\n--- '%s' の詳細 ---\n", topicName)
	metadata, err := admin.DescribeTopics([]string{topicName})
	if err != nil {
		log.Fatalf("トピック詳細の取得に失敗しました: %v", err)
	}
	for _, meta := range metadata {
		fmt.Printf("  topic: %s\n", meta.Name)
		for _, p := range meta.Partitions {
			fmt.Printf("  partition=%d, leader=%d, replicas=%v, isr=%v\n",
				p.ID, p.Leader, p.Replicas, p.Isr,
			)
		}
	}

	// --- Consumer Groupの一覧を取得する ---
	fmt.Println("\n--- Consumer Group一覧 ---")
	groups, err := admin.ListConsumerGroups()
	if err != nil {
		log.Fatalf("Consumer Group一覧の取得に失敗しました: %v", err)
	}
	if len(groups) == 0 {
		fmt.Println("  (なし)")
	}
	for groupID, protocolType := range groups {
		fmt.Printf("  groupID=%-30s type=%s\n", groupID, protocolType)
	}

	// --- トピックを削除する---
	err = admin.DeleteTopic(topicName)
	if err != nil {
		log.Fatalf("トピックの削除に失敗しました: %v", err)
	}
	fmt.Printf("トピックを削除しました: %s\n", topicName)
}

// *string を簡潔に書くためのヘルパー
func strPtr(s string) *string {
	return &s
}
