// Package location 负责按设备过滤重复定位，坐标统一为整数微度。
package location

import "strings"

// Point 按经度、纬度保存，同一地点的不同小数写法会得到相同的值。
type Point struct {
	Lng, Lat int32
}

// ParsePoint 把两个坐标作为一组校验。设备用零点表示从未定位，赤道或本初子午线仍是有效位置。
func ParsePoint(lng, lat string) (Point, bool) {
	x, okX := microdegrees(lng, 180)
	y, okY := microdegrees(lat, 90)
	if !okX || !okY || x == 0 && y == 0 {
		return Point{}, false
	}
	return Point{x, y}, true
}

// microdegrees 只接受设备的定长十进制文本，先检查原始范围，再按第七位小数四舍五入。
func microdegrees(s string, limit int32) (int32, bool) {
	s = strings.TrimSpace(s)
	if s == "" || len(s) > 14 {
		return 0, false
	}
	sign := int32(1)
	if s[0] == '-' || s[0] == '+' {
		if s[0] == '-' {
			sign = -1
		}
		s = s[1:]
	}
	whole, frac, dot := strings.Cut(s, ".")
	if whole == "" || dot && frac == "" {
		return 0, false
	}
	var degrees int32
	for i := range len(whole) {
		if whole[i] < '0' || whole[i] > '9' {
			return 0, false
		}
		degrees = degrees*10 + int32(whole[i]-'0')
		if degrees > limit {
			return 0, false
		}
	}
	value := degrees * 1_000_000
	unit := int32(100_000)
	for i := range len(frac) {
		c := frac[i]
		if c < '0' || c > '9' || degrees == limit && c != '0' {
			return 0, false
		}
		if i < 6 {
			value += int32(c-'0') * unit
			unit /= 10
		} else if i == 6 && c >= '5' {
			value++
		}
	}
	return sign * value, true
}
