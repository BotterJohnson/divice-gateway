// 本文件基于 2026-12-10 线上真实日志构建回归测试，覆盖真实原始短登录帧、全机型登录、
// 高位 rtype（>MaxInt32）、09C1 停止通知、09CB 处方表应答及多设备突发并发登录场景。
package redisyun_test

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"gateway-szld/internal/redisyun/protocol"
)

// TestProdLogRawShortLogonFrames 直接回放线上日志捕获的两帧真实 46 字节短登录原始报文
// （无 20 字节 CCID 字段，总长 46B = 14B 帧头地址 + 2B 长度 001c + 28B 指令与正文 + 2B CRC16）。
func TestProdLogRawShortLogonFrames(t *testing.T) {
	srv, mr, captured, mu, _ := newTestEnv(t, false, false)

	cases := []struct {
		name      string
		rawHex    string
		wantMacNo string
		wantMType string
		wantRType uint64
		wantIMEI  string
	}{
		{
			name:      "13:18:30_0866663067140622",
			rawHex:    "3aa3000000060866663067140622001c0901000080030000000d0000000008666630671406220000000000004bac",
			wantMacNo: "0866663067140622",
			wantMType: "8003",
			wantRType: 13,
			wantIMEI:  "0866663067140622",
		},
		{
			name:      "13:39:02_0868777056420510",
			rawHex:    "3aa3000000060868777056420510001c0901000080030000000d000000000868777056420510000000000000cbd6",
			wantMacNo: "0868777056420510",
			wantMType: "8003",
			wantRType: 13,
			wantIMEI:  "0868777056420510",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := hex.DecodeString(tc.rawHex)
			if err != nil {
				t.Fatalf("解码原始 hex 失败: %v", err)
			}

			// 1. 协议层校验：帧头、CRC16、声明长度、短包标记均应精确命中
			if !protocol.IsDeviceFrame(raw) {
				t.Fatalf("真实报文未被识别为设备帧")
			}
			hdr, err := protocol.ParseFrameHeader(raw)
			if err != nil {
				t.Fatalf("ParseFrameHeader 失败: %v", err)
			}
			if !hdr.CRCMatch {
				t.Fatalf("真实线上报文 CRC16 校验失败: raw=%s", tc.rawHex)
			}
			if !hdr.LenMatch {
				t.Fatalf("真实线上报文声明长度校验失败: len=%d declared=%d", len(raw), hdr.DeclaredLen)
			}
			if hdr.MacNo.String() != tc.wantMacNo {
				t.Fatalf("机号不匹配: got=%s want=%s", hdr.MacNo.String(), tc.wantMacNo)
			}

			payload, mtype, short := protocol.ParseLogon(raw, hdr)
			if short {
				t.Fatal("46 字节无 CCID 登录帧的基础字段完整")
			}
			if payload["ccid"] != "" {
				t.Fatalf("ccid = %q，期望空字符串", payload["ccid"])
			}
			if mtype != tc.wantMType || payload["mtype"] != tc.wantMType {
				t.Fatalf("mtype 不匹配: got=%q want=%q", mtype, tc.wantMType)
			}
			if payload["rtype"] != tc.wantRType {
				t.Fatalf("rtype 不匹配: got=%v want=%d", payload["rtype"], tc.wantRType)
			}
			if payload["imei"] != tc.wantIMEI {
				t.Fatalf("imei 不匹配: got=%v want=%q", payload["imei"], tc.wantIMEI)
			}

			// 2. 端到端 UDP 回放：仍正常回包 090100+CRC16，并写入 Redis 与投递 logon 回调
			reply := sendUDPAndReadReply(t, srv.Addr(), raw)
			wantReply := protocol.BuildLogonReply(raw[:14])
			if hex.EncodeToString(reply) != hex.EncodeToString(wantReply) {
				t.Fatalf("登录应答不匹配: got=%x want=%x", reply, wantReply)
			}
			if got, err := mr.Get(tc.wantMacNo + "_mtype"); err != nil || got != tc.wantMType {
				t.Fatalf("Redis _mtype 异常: got=%q err=%v", got, err)
			}
			if got, err := mr.Get(tc.wantMacNo + "_is_first_login"); err != nil || got != "1" {
				t.Fatalf("Redis _is_first_login 异常: got=%q err=%v", got, err)
			}
			if !mr.Exists(tc.wantMacNo + ":COM") {
				t.Fatalf("缺少 Redis %s:COM", tc.wantMacNo)
			}

			// 每个子用例独立校验自己的回调到达，避免在 IDE 里单独跑某一条子用例时超时。
			waitFor(t, 2*time.Second, func() bool {
				mu.Lock()
				defer mu.Unlock()
				for _, cb := range *captured {
					if cb.Path == "/api/device/notify/type/logon" && cb.Values.Get("macno") == tc.wantMacNo {
						return cb.Values.Has("ccid") && cb.Values.Get("ccid") == ""
					}
				}
				return false
			}, "等待短登录包回调 "+tc.wantMacNo)
		})
	}
}

// buildProdLogonPacket 按线上登录日志还原完整的 66 字节 0901 登录帧（含 20B CCID 与 CRC16）。
func buildProdLogonPacket(t *testing.T, macno, mtype string, rtype uint32, addr uint32, imei, ccid string) []byte {
	t.Helper()
	mtypeBytes, err := hex.DecodeString(mtype)
	if err != nil || len(mtypeBytes) != 2 {
		t.Fatalf("非法 mtype=%q: %v", mtype, err)
	}
	imeiBytes, err := hex.DecodeString(imei)
	if err != nil || len(imeiBytes) != 8 {
		t.Fatalf("非法 imei=%q: %v", imei, err)
	}
	body := make([]byte, 46)
	copy(body[2:4], mtypeBytes)
	binary.BigEndian.PutUint32(body[4:8], rtype)
	binary.BigEndian.PutUint32(body[8:12], addr)
	copy(body[12:20], imeiBytes)
	copy(body[26:46], []byte(ccid))
	return buildDevicePacket(0x06, macno, 0x09, 0x01, body)
}

// TestProdLogReplayAllEventTypes 还原 2026-12-10 线上日志中的代表性机型登录、09C1 停止通知
// 与 09CB 处方表应答，验证并发突发回放下的协议兼容、Redis 写入与 HTTP 回调。
func TestProdLogReplayAllEventTypes(t *testing.T) {
	srv, mr, captured, mu, _ := newTestEnv(t, false, false)

	// 覆盖线上日志中出现的所有不同机型与边界 rtype（含 2147483669 > math.MaxInt32）
	logons := []struct {
		macno string
		mtype string
		rtype uint32
		ccid  string
	}{
		{"0868777056419165", "808c", 15, "898604E6192391461728"},
		{"0862813089886975", "0011", 30, "898608841926D0010664"},
		{"0862813089839719", "0084", 12, "898608841926D0010619"},
		{"0866663065397026", "8069", 11, "898604E6192390335970"},
		{"0868377079796457", "808e", 15, "898608861925D1756391"},
		{"0868377077806613", "0090", 16, "89860884192600000000"},
		{"0868377079803600", "008c", 13, "898608861925D1756435"},
		{"0868377073622923", "8003", 21, "898608861925D0963904"},
		{"0868777056365111", "8011", 31, "898604E6192391461743"},
		{"0867523073034053", "0003", 20, "898604E6192391499902"},
		{"0868377073936562", "8064", 10, "898604A2192171815515"},
		{"0866663067128403", "008a", 10, "898604E6192391463156"},
		{"0868377074691505", "0040", 10, "898608861925D1756234"},
		{"0866663067130508", "8014", 2147483669, "898604E6192391463124"}, // 0x80000015，验证无符号 32 位不溢出
	}

	// 模拟线上 12:05:41 / 13:16:52 的多设备并发登录突发
	var wg sync.WaitGroup
	for _, item := range logons {
		tc := item
		wg.Go(func() {
			pkt := buildProdLogonPacket(t, tc.macno, tc.mtype, tc.rtype, 0, tc.macno, tc.ccid)
			reply := sendUDPAndReadReply(t, srv.Addr(), pkt)
			want := protocol.BuildLogonReply(pkt[:14])
			if hex.EncodeToString(reply) != hex.EncodeToString(want) {
				t.Errorf("设备 %s 登录应答不匹配: got=%x want=%x", tc.macno, reply, want)
			}
		})
	}
	wg.Wait()

	// 校验每个设备的 Redis 缓存与回调参数
	for _, tc := range logons {
		if got, err := mr.Get(tc.macno + "_mtype"); err != nil || got != tc.mtype {
			t.Fatalf("设备 %s _mtype 异常: got=%q want=%q err=%v", tc.macno, got, tc.mtype, err)
		}
	}

	// 回放线上两条 09C1 停止通知（sysnum=0, stop_type=A0）
	stops := []string{"0868777056400751", "0868377079809888"}
	for _, macno := range stops {
		body := []byte{
			0x01,                   // 子类型 1
			0x00, 0x00, 0x00, 0x00, // sysnum = 0
			0xA0, // stop_type = "A0"
		}
		pkt := buildDevicePacket(0x06, macno, 0x09, 0xC1, body)
		reply := sendUDPAndReadReply(t, srv.Addr(), pkt)
		want := protocol.BuildOnlineReplyNewAck(pkt[:14], 0)
		if hex.EncodeToString(reply) != hex.EncodeToString(want) {
			t.Fatalf("设备 %s 09C1 ACK 不匹配: got=%x want=%x", macno, reply, want)
		}
	}

	// 回放线上典型 09CB 处方表应答（含 prescription_no > 127 的无符号字节 137/246/250）
	prescriptions := []struct {
		macno string
		no    byte
	}{
		{"0862813081106075", 137},
		{"0862813089879236", 246},
		{"0862813083760168", 250},
		{"0862813089846839", 65},
		{"0868377079759687", 170},
	}
	conn, err := net.DialUDP("udp4", nil, srv.Addr())
	if err != nil {
		t.Fatalf("DialUDP 失败: %v", err)
	}
	defer conn.Close()
	for _, p := range prescriptions {
		pkt := buildDevicePacket(0x06, p.macno, 0x09, 0xCB, []byte{0x01, p.no})
		if _, err := conn.Write(pkt); err != nil {
			t.Fatalf("发送 09CB 失败: %v", err)
		}
	}

	for _, p := range prescriptions {
		waitFor(t, 2*time.Second, func() bool {
			return mr.Exists(p.macno + ":09CB")
		}, "等待写入 "+p.macno+":09CB")

		rawJSON, err := mr.Get(p.macno + ":09CB")
		if err != nil {
			t.Fatalf("读取 %s:09CB 失败: %v", p.macno, err)
		}
		var doc struct {
			CTime int64 `json:"ctime"`
			Data  struct {
				MacNo          string `json:"macno"`
				Result         int    `json:"result"`
				PrescriptionNo int    `json:"prescription_no"`
			} `json:"data"`
		}
		if err := json.Unmarshal([]byte(rawJSON), &doc); err != nil {
			t.Fatalf("解析 %s:09CB JSON 失败: %v", p.macno, err)
		}
		if doc.Data.MacNo != p.macno || doc.Data.Result != 1 || doc.Data.PrescriptionNo != int(p.no) {
			t.Fatalf("09CB 内容不匹配: got=%+v want macno=%s result=1 no=%d", doc.Data, p.macno, p.no)
		}
	}

	// 等待全部 14 次 logon + 2 次 09C1 stop 回调到达（09CB 无回调）
	wantCallbacks := len(logons) + len(stops)
	waitFor(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(*captured) >= wantCallbacks
	}, "等待全部线上样本回调到达")

	mu.Lock()
	logonByMac := make(map[string]capturedCallback)
	stopByMac := make(map[string]capturedCallback)
	for _, cb := range *captured {
		switch cb.Path {
		case "/api/device/notify/type/logon":
			logonByMac[cb.Values.Get("macno")] = cb
		case "/api/device/notify/type/stop":
			stopByMac[cb.Values.Get("data[macno]")] = cb
		}
	}
	mu.Unlock()

	for _, tc := range logons {
		cb, ok := logonByMac[tc.macno]
		if !ok {
			t.Fatalf("缺少设备 %s 的 logon 回调", tc.macno)
		}
		if cb.Values.Get("mtype") != tc.mtype ||
			cb.Values.Get("rtype") != strconv.FormatUint(uint64(tc.rtype), 10) ||
			cb.Values.Get("ccid") != tc.ccid {
			t.Fatalf("设备 %s logon 回调字段不匹配: %v", tc.macno, cb.Values)
		}
	}
	for _, macno := range stops {
		cb, ok := stopByMac[macno]
		if !ok {
			t.Fatalf("缺少设备 %s 的 09C1 stop 回调", macno)
		}
		if cb.Values.Get("code") != "1" ||
			cb.Values.Get("msg") != "设备停止运行" ||
			cb.Values.Get("data[sysnum]") != "0" ||
			cb.Values.Get("data[stop_type]") != "A0" ||
			cb.Values.Get("data[mactype]") != "stop" {
			t.Fatalf("设备 %s 09C1 stop 回调字段不匹配: %v", macno, cb.Values)
		}
	}

	snap := srv.Metrics().Snapshot()
	if snap.PacketsDroppedFull != 0 || snap.CRCMismatches != 0 || snap.LenMismatches != 0 {
		t.Fatalf("线上样本回放指标异常: %+v", snap)
	}
}
