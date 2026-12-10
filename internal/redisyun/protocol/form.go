// 本文件实现与 PHP http_build_query 兼容的表单编码，用于向平台回调接口提交数据。
package protocol

import (
	"net/url"
	"sort"
	"strconv"
	"strings"
)

// EncodePHPForm 按 PHP http_build_query 的规则编码表单数据：嵌套 map 展开为 key[a][b]，
// 切片展开为 key[0]、key[1]，nil 跳过，键按字典序排序以保证输出稳定。
func EncodePHPForm(data map[string]any) string {
	pairs := make([]string, 0, len(data))
	for _, key := range sortedKeys(data) {
		appendFormPairs(&pairs, key, data[key])
	}
	return strings.Join(pairs, "&")
}

// appendFormPairs 递归展开 value，prefix 为尚未 URL 编码的键路径，如 mattress[top_left]。
func appendFormPairs(pairs *[]string, prefix string, value any) {
	switch v := value.(type) {
	case nil:
		return
	case map[string]any:
		for _, key := range sortedKeys(v) {
			appendFormPairs(pairs, prefix+"["+key+"]", v[key])
		}
	case []string:
		for i, item := range v {
			appendFormPairs(pairs, prefix+"["+strconv.Itoa(i)+"]", item)
		}
	case []any:
		for i, item := range v {
			appendFormPairs(pairs, prefix+"["+strconv.Itoa(i)+"]", item)
		}
	default:
		text, ok := formScalar(value)
		if !ok {
			// 不支持的类型直接丢弃，避免拼出 PHP 端无法解析的值。
			return
		}
		*pairs = append(*pairs, phpQueryEscape(prefix)+"="+phpQueryEscape(text))
	}
}

// phpQueryEscape 按 PHP http_build_query 默认的 RFC 1738 规则转义，额外将 '~' 编码为 %7E。
func phpQueryEscape(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "~", "%7E")
}

// formScalar 把标量转成 PHP 语义的字符串，布尔值为 "1" / "0"，空字符串编码为 key=。
func formScalar(value any) (string, bool) {
	switch v := value.(type) {
	case string:
		return v, true
	case bool:
		if v {
			return "1", true
		}
		return "0", true
	case int:
		return strconv.Itoa(v), true
	case int8:
		return strconv.FormatInt(int64(v), 10), true
	case int16:
		return strconv.FormatInt(int64(v), 10), true
	case int32:
		return strconv.FormatInt(int64(v), 10), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case uint:
		return strconv.FormatUint(uint64(v), 10), true
	case uint8:
		return strconv.FormatUint(uint64(v), 10), true
	case uint16:
		return strconv.FormatUint(uint64(v), 10), true
	case uint32:
		return strconv.FormatUint(uint64(v), 10), true
	case uint64:
		return strconv.FormatUint(v, 10), true
	case float32:
		return strconv.FormatFloat(float64(v), 'f', -1, 32), true
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), true
	}
	return "", false
}

// sortedKeys 返回 map 的有序键，保证编码结果可复现。
func sortedKeys(data map[string]any) []string {
	keys := make([]string, 0, len(data))
	for key := range data {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
