// 本文件实现与 PHP EasySwoole Request::getRequestParam() 语义一致的 HTTP 参数提取器。
// COMPAT: 对应 PHP Request.php:71 (array_merge($this->getParsedBody(), $this->getQueryParams()))，
// PostForm 字段先入，同名 Query 参数覆盖 PostForm；同时兼容 application/json 请求体。
package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
)

const maxRequestBodyBytes = 1 << 20 // 限制单次控制请求体最大 1 MiB，防恶意大包打满内存

// RequestParams 保存合并后的请求参数快照，同时保留原始嵌套值（如 sendMessage 的 data 数组）。
type RequestParams struct {
	values map[string]any
}

// ParseRequestParams 从 Gin 请求中解析并合并表单/JSON 请求体与 Query 参数。
func ParseRequestParams(c *gin.Context) *RequestParams {
	merged := make(map[string]any)

	if c.Request.Body != nil {
		ct := strings.ToLower(c.ContentType())
		switch {
		case strings.Contains(ct, "application/json"):
			raw, err := io.ReadAll(io.LimitReader(c.Request.Body, maxRequestBodyBytes))
			if err == nil && len(raw) > 0 {
				var bodyMap map[string]any
				if json.Unmarshal(raw, &bodyMap) == nil {
					for k, v := range bodyMap {
						merged[k] = v
					}
				}
			}
		case strings.Contains(ct, "multipart/form-data"):
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxRequestBodyBytes)
			if err := c.Request.ParseMultipartForm(maxRequestBodyBytes); err == nil && c.Request.MultipartForm != nil {
				for k, vals := range c.Request.MultipartForm.Value {
					if len(vals) > 0 {
						setParamKey(merged, k, vals[len(vals)-1])
					}
				}
			}
		default:
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxRequestBodyBytes)
			if err := c.Request.ParseForm(); err == nil {
				for k, vals := range c.Request.PostForm {
					if len(vals) > 0 {
						setParamKey(merged, k, vals[len(vals)-1])
					}
				}
			}
		}
	}

	// Query 参数覆盖同名 PostForm 参数，严格对齐 PHP array_merge($parsedBody, $queryParams)。
	for k, vals := range c.Request.URL.Query() {
		if len(vals) > 0 {
			setParamKey(merged, k, vals[len(vals)-1])
		}
	}

	return &RequestParams{values: merged}
}

// setParamKey 兼容 PHP 表单方括号语法（如 data[udid]=xxx -> merged["data"]["udid"]="xxx"）。
func setParamKey(dst map[string]any, key, val string) {
	if open := strings.IndexByte(key, '['); open > 0 && strings.HasSuffix(key, "]") {
		parent := key[:open]
		child := key[open+1 : len(key)-1]
		if child != "" && !strings.ContainsAny(child, "[]") {
			sub, ok := dst[parent].(map[string]any)
			if !ok {
				sub = make(map[string]any)
				dst[parent] = sub
			}
			sub[child] = val
			return
		}
	}
	dst[key] = val
}

// Raw 返回底层参数映射副本，供 start 超时回调等场景序列化使用。
func (p *RequestParams) Raw() map[string]any {
	out := make(map[string]any, len(p.values))
	for k, v := range p.values {
		out[k] = v
	}
	return out
}

// String 获取指定键的字符串值，缺省返回 defaultVal。
func (p *RequestParams) String(key, defaultVal string) string {
	v, ok := p.values[key]
	if !ok || v == nil {
		return defaultVal
	}
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case int64:
		return strconv.FormatInt(x, 10)
	case bool:
		if x {
			return "1"
		}
		return "0"
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return fmt.Sprint(x)
		}
		return string(b)
	}
}

// RawValue 返回指定键的原始值（可能是 string、map 或 slice）。
func (p *RequestParams) RawValue(key string) (any, bool) {
	v, ok := p.values[key]
	return v, ok
}

// Uint64 按 PHP 弱类型语义解析非负整数，空值或非法值返回 defaultVal。
func (p *RequestParams) Uint64(key string, defaultVal uint64) uint64 {
	s := strings.TrimSpace(p.String(key, ""))
	if s == "" {
		return defaultVal
	}
	if n, err := strconv.ParseUint(s, 10, 64); err == nil {
		return n
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil && f >= 0 {
		return uint64(f)
	}
	return defaultVal
}

// Uint8 按 PHP (int)&0xFF 语义解析单字节无符号整数，缺省返回 defaultVal。
func (p *RequestParams) Uint8(key string, defaultVal uint8) uint8 {
	s := strings.TrimSpace(p.String(key, ""))
	if s == "" {
		return defaultVal
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return uint8(n & 0xFF)
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return uint8(int64(f) & 0xFF)
	}
	return defaultVal
}
