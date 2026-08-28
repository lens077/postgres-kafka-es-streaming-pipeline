package pkg

import "strings"

// TopicToIndex 将 Kafka Topic 转换为 ES 索引名
func TopicToIndex(topic, prefix, targetPrefix string) string {
	s := topic
	if prefix != "" {
		s = strings.TrimPrefix(topic, prefix)
	}
	return targetPrefix + strings.ReplaceAll(s, ".", "_")
}

func TopicToVersionedIndex(topic, prefix, targetPrefix, suffix string) string {
	return TopicToIndex(topic, prefix, targetPrefix) + suffix
}
