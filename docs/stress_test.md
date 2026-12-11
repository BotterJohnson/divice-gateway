# 实际压测

> **（弃用）** 本文件是 2026-12-09 一次 `BenchmarkGatewayConcurrentThroughput` 的 GoLand 控制台原始输出，含 GOROOT/dlv 调试器路径等无关信息，无分析结论。
> 同一组数据已在 [消息网关性能压测对比报告](message-gateway-benchmark-2026-12-09.md) 中正式整理并附瓶颈分析，请以该报告为准。本文件仅作原始记录留存，不再维护。

GOROOT=D:\Golang #gosetup
GOPATH=C:\Users\wongt\go #gosetup
D:\Golang\bin\go.exe test -c -o C:\Users\wongt\AppData\Local\JetBrains\GoLand2026.3\tmp\GoLand\___1gateway_szld_internal_message_test__BenchmarkGatewayConcurrentThroughput.test.exe -gcflags "all=-N -l" gateway-szld/internal/message/test #gosetup
"D:\Botter\SoftWare\GolangIdea\GoLand 2026.3.1\plugins\go-plugin\lib\dlv\windows\dlv.exe" --listen=127.0.0.1:57045 --headless=true --api-version=2 --check-go-version=false --only-same-user=false exec C:\Users\wongt\AppData\Local\JetBrains\GoLand2026.3\tmp\GoLand\___1gateway_szld_internal_message_test__BenchmarkGatewayConcurrentThroughput.test.exe -- -test.v -test.paniconexit0 -test.bench ^\QBenchmarkGatewayConcurrentThroughput\E$ -test.run ^$ #gosetup
API server listening at: 127.0.0.1:57045
goos: windows
goarch: amd64
pkg: gateway-szld/internal/message/test
cpu: AMD Ryzen 7 7735U with Radeon Graphics         
BenchmarkGatewayConcurrentThroughput
BenchmarkGatewayConcurrentThroughput/target_1000_pkt_s
BenchmarkGatewayConcurrentThroughput/target_1000_pkt_s-16         	       1	         5.000 clients	       994.6 forwarded-pkt/s	         0 loss-pct	       999.6 sent-pkt/s
BenchmarkGatewayConcurrentThroughput/target_2000_pkt_s
BenchmarkGatewayConcurrentThroughput/target_2000_pkt_s-16         	       1	         5.000 clients	      1994 forwarded-pkt/s	         0 loss-pct	      1999 sent-pkt/s
BenchmarkGatewayConcurrentThroughput/target_4000_pkt_s
BenchmarkGatewayConcurrentThroughput/target_4000_pkt_s-16         	       1	         5.000 clients	      3988 forwarded-pkt/s	         0 loss-pct	      3998 sent-pkt/s
BenchmarkGatewayConcurrentThroughput/target_5000_pkt_s
BenchmarkGatewayConcurrentThroughput/target_5000_pkt_s-16         	       1	         5.000 clients	      4989 forwarded-pkt/s	         0 loss-pct	      4999 sent-pkt/s
BenchmarkGatewayConcurrentThroughput/target_6000_pkt_s
BenchmarkGatewayConcurrentThroughput/target_6000_pkt_s-16         	       1	         5.000 clients	      5983 forwarded-pkt/s	         0 loss-pct	      5998 sent-pkt/s
BenchmarkGatewayConcurrentThroughput/target_7000_pkt_s
BenchmarkGatewayConcurrentThroughput/target_7000_pkt_s-16         	       1	         5.000 clients	      6984 forwarded-pkt/s	         0 loss-pct	      6994 sent-pkt/s
BenchmarkGatewayConcurrentThroughput/target_8000_pkt_s
BenchmarkGatewayConcurrentThroughput/target_8000_pkt_s-16         	       1	         5.000 clients	      7433 forwarded-pkt/s	         6.763 loss-pct	      7989 sent-pkt/s
BenchmarkGatewayConcurrentThroughput/target_16000_pkt_s
BenchmarkGatewayConcurrentThroughput/target_16000_pkt_s-16        	       1	         5.000 clients	      9750 forwarded-pkt/s	        38.23 loss-pct	     15994 sent-pkt/s
BenchmarkGatewayConcurrentThroughput/target_32000_pkt_s
BenchmarkGatewayConcurrentThroughput/target_32000_pkt_s-16        	       1	         5.000 clients	      9343 forwarded-pkt/s	        70.34 loss-pct	     31939 sent-pkt/s
PASS
