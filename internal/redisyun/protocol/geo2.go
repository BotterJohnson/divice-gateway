package protocol

import (
	"encoding/binary"
	"encoding/json/v2"
	"errors"
)

// Geo2Reply 保留原始标识和格式，采集失败时省略样本。
type Geo2Reply struct {
	Status byte        `json:"status"`
	Format byte        `json:"format"`
	Sample *Geo2Sample `json:"sample,omitempty"`
}

// Geo2Sample 保留设备上报的九个字段，包括空字符串和零值。
type Geo2Sample struct {
	Diu        string `json:"diu"`
	AccessType int    `json:"accesstype"`
	CDMA       int    `json:"cdma"`
	Network    string `json:"network"`
	BTS        string `json:"bts"`
	NearBTS    string `json:"nearbts"`
	HistoryBTS string `json:"historybts"`
	MMAC       string `json:"mmac"`
	MACs       string `json:"macs"`
}

// ParseGeo2 仅解析一条完整的 0x06 地址 0x09CC 应答，失败标识不解析数据区。
func ParseGeo2(data []byte) (Geo2Reply, error) {
	if len(data) < 24 || !IsDeviceFrame(data) || data[addrTypeIndex] != 6 {
		return Geo2Reply{}, errors.New("09CC 帧头错误")
	}
	h, err := ParseFrameHeader(data)
	if err != nil || !h.LenMatch || !h.CRCMatch || h.CmdHex != "09CC" {
		return Geo2Reply{}, errors.New("09CC 帧校验失败")
	}
	body := data[22 : len(data)-crcLen]
	if int(binary.BigEndian.Uint16(data[20:22])) != len(body) {
		return Geo2Reply{}, errors.New("09CC 数据长度错误")
	}
	reply := Geo2Reply{Status: data[18], Format: data[19]}
	if reply.Status != 0 {
		return reply, nil
	}
	if reply.Format != 1 {
		return Geo2Reply{}, errors.New("09CC 格式错误")
	}
	var fields struct {
		Diu        *string `json:"diu"`
		AccessType *int    `json:"accesstype"`
		CDMA       *int    `json:"cdma"`
		Network    *string `json:"network"`
		BTS        *string `json:"bts"`
		NearBTS    *string `json:"nearbts"`
		HistoryBTS *string `json:"historybts"`
		MMAC       *string `json:"mmac"`
		MACs       *string `json:"macs"`
	}
	if json.Unmarshal(body, &fields, json.RejectUnknownMembers(true)) != nil ||
		fields.Diu == nil || fields.AccessType == nil || fields.CDMA == nil ||
		fields.Network == nil || fields.BTS == nil || fields.NearBTS == nil ||
		fields.HistoryBTS == nil || fields.MMAC == nil || fields.MACs == nil {
		return Geo2Reply{}, errors.New("09CC 样本无效")
	}
	reply.Sample = &Geo2Sample{
		Diu: *fields.Diu, AccessType: *fields.AccessType, CDMA: *fields.CDMA,
		Network: *fields.Network, BTS: *fields.BTS, NearBTS: *fields.NearBTS,
		HistoryBTS: *fields.HistoryBTS, MMAC: *fields.MMAC, MACs: *fields.MACs,
	}
	return reply, nil
}
