# Cost Comparison: Lake Stream vs. Managed Cloud Kafka

> **Disclaimer:** The figures below are rough, order-of-magnitude monthly on-demand USD estimates (circa 2026 list prices) intended for architectural comparison rather than exact billing quotes. Actual costs vary by region, committed-use/reserved discounts, compression ratios, and operational overhead (self-hosted infrastructure figures exclude SRE/ops labor; managed offerings include patching, control-plane management, and vendor SLA).

---

## 1. Benchmark-Anchored Baseline Workload

All estimates are anchored to the **un-overloaded 30-minute 6-host cloud Kafka benchmark** recorded in [docs/profiling.md (Section 10.1)](profiling.md):

| Dimension | Baseline Assumption |
|---|---|
| **Sustained Throughput** | **`70 MB/s` Produce + `70 MB/s` Live Consume** (`~72.5k rec/s` @ `1 KiB`, `16` partitions, `RF = 3`, multi-AZ) |
| **Measured Latency (Lake Stream)** | Produce `p50 1.7 ms` / `p99 5.6 ms`; Consume poll `p50 650 µs` / `p99 2.0 ms`; **Live E2E `avg 3.3 ms` / `p99 6.7 ms`**, `0` errors |
| **Monthly Ingest Volume** | `70 MB/s × 30 days ≈ 180 TB/month` (`6 TB/day`) |
| **7-Day Logical Retention** | **`42 TB` logical** (`6 TB/day × 7 days`) |
| **Traditional Kafka Storage (`RF = 3` SSD)** | `3 × 42 TB + ~20% headroom ≈ 150 TB` provisioned cloud block SSD (for 1-day retention: `~24 TB`) |
| **Lake Stream Storage (RAM + S3/COS/OSS)** | **1 copy** in object storage (`~25–42 TB` depending on LZ4/Zstd compressibility), `~1.8M` `PUT` requests/month at `~100 MiB` extents (`< $10/mo` request cost), zero broker data disks |

---

## 2. Rough Monthly Cost Comparison (USD / Month, On-Demand)

| Platform / Offering | Compute / Bandwidth | 7-Day Storage (`42 TB` logical) | Cross-AZ Replication Tax | **Est. Total (7-Day)** | **Est. Total (1-Day Only)** |
|---|---:|---:|---:|---:|---:|
| **Lake Stream on Tencent Cloud / Aliyun** (`4× 2C8G` EN+Broker + `4C8G` Mgr/MySQL + COS/OSS) | `~$350 – $500` | `~$450 – $840` (`COS/OSS`) | **`$0`** *(free intra-VPC)* | **`~$850 – $1,350`** | **`~$450 – $650`** |
| **Lake Stream on AWS EC2 + S3** (`RF = 3` cross-AZ) | `~$450 – $550` | `~$580 – $970` (`S3 Std`) | **`~$7,200`** *(360 TB @ `$0.02/GB`)* | **`~$8,200 – $8,700`** *(or `~$1.1k` single-AZ + fast S3)* | `~$7,800` *(or `~$700` single-AZ)* |
| **AWS MSK Provisioned** (`6× kafka.m7g.xlarge`, EBS `gp3`) | `~$1,150` | `~$15,000` (`150 TB @ $0.10`) | `$0` *(waived inside MSK)* | **`~$16,150`** | `~$3,550` (`24 TB`) |
| **AWS MSK + Tiered Storage** (`1d EBS + 6d S3 Tiered`) | `~$1,150` | `~$2,400` EBS + `~$1,440` Tiered (`$0.04/GB`) | `$0` *(waived inside MSK)* | **`~$5,000`** | `~$3,550` |
| **AWS MSK Serverless** (`$0.10/GB` in, `$0.05/GB` out) | `~$27,570` *(usage)* | `~$4,200` (`42 TB @ $0.10`) | `$0` | **`~$31,800`** | `~$28,200` |
| **Tencent Cloud CKafka** (Pro Multi-AZ, `100 MB/s` tier) | `~$1,100 – $1,650` | `~$10,500 – $16,500` (`150 TB` CBS) | `$0` | **`~$11,600 – $18,000`** | `~$2,800 – $4,300` |
| **Alibaba Cloud ApsaraMQ Kafka** (Pro Multi-AZ, `100 MB/s`) | `~$1,250 – $1,800` | `~$15,000 – $21,000` (`150 TB` ESSD) | `$0` | **`~$16,000 – $22,800`** | `~$3,650 – $5,200` |
| **GCP Managed Service for Kafka** (`~24 vCPU / 96 GiB`) | `~$2,300` | `~$15,000` (`150 TB @ $0.10`) | `$0` *(internal)* | **`~$17,300`** | `~$4,700` |
| **Azure Event Hubs Dedicated** (`1–2 CU`, Kafka API) | `~$5,000 – $10,000` | `~$2,500 – $3,200` *(excess > 10–20 TB)* | `$0` | **`~$8,000 – $13,000`** | `~$5,000 – $10,000` |

---

## 3. Primary Economic Drivers

### 3.1 Storage Amplification (~20–30× Lower Storage Cost)
- **Traditional Kafka (`RF = 3` on block SSD):** Stores 3 full replicas on `~$0.10/GB/month` EBS/CBS/ESSD (`~$0.30` per logical GB/month before headroom). At 7-day retention (`42 TB` logical), storage alone accounts for **75–93%** of the managed Kafka bill (`$10.5k–$21k/month`).
- **Lake Stream (`RAM + S3/COS/OSS`):** Hot writes live in volatile RAM arenas and flush **1 compressed v4 SST copy** to object storage (`~$0.017–$0.023/GB/month`, or `~$0.01` per logical GB/month at 2:1 LZ4/Zstd compression). Because extents batch to `~100–256 MiB`, S3/COS `PUT` request fees remain negligible (`< $10/month` at `180 TB/month`).
- **Longer retention amplifies the gap:** At 30-day retention (`180 TB` logical), traditional Kafka SSD costs jump to `~$55k–$75k/month`, whereas Lake Stream stays around `~$2.5k–$4.5k/month` (and even lower with S3/COS Intelligent-Tiering or Standard-IA lifecycle rules).

### 3.2 Rust Compute Density (~3× Fewer vCPUs)
- In Section 10.1 of [docs/profiling.md](profiling.md), the entire `70 MB/s` `RF = 3` multi-AZ cluster ran at **`~40%` average CPU across only `8` data-plane vCPUs** (`4 × 2C8G` VMs hosting both `extent-node` and `lake-broker`) plus a `4C8G` control-plane VM at **`< 3%` CPU** (`stream-manager` `15–16 MiB` RSS, `lake-broker` `22–29 MiB` RSS, zero JVM GC pauses).
- Compute stays under `~$350–$550/month` on-demand (and `~$200–$300/month` on 1-year reserved or spot instances, leveraging `IsolateMode::Panic` + `SIGTERM` S3 drain).

### 3.3 Cloud Cross-AZ Network Pricing (China Clouds vs. AWS / GCP / Azure)
- **Tencent Cloud & Alibaba Cloud (`$0` intra-VPC cross-AZ traffic):**
  - Cross-AZ `RF = 3` replication incurs zero transfer fee, making Lake Stream **`~8–15×` cheaper** than CKafka / ApsaraMQ / MSK Provisioned and **`~4–5×` cheaper** than AWS MSK + Tiered Storage — while still delivering **`6.7 ms` p99 E2E** with multi-AZ RAM replication.
- **AWS / GCP / Azure (`~$0.02/GB` cross-AZ transfer for self-hosted VMs):**
  - Replicating `180 TB/month` across AZs on self-hosted EC2/GCE VMs generates `2 × 180 TB = 360 TB/month` of inter-AZ traffic (`~$7,200/month`), which managed services like MSK waive internally.
  - On clouds with steep cross-AZ VM transfer fees, Lake Stream deployments can preserve the `~10×` cost advantage by running **single-AZ `RF = 2` (or `RF = 3`) + fast S3 flush** (zero cross-AZ VM transfer; S3 provides multi-AZ durability within seconds) or pairing with low-latency single-AZ object tiers such as S3 Express One Zone.

---

## 4. Related Documents

- [docs/profiling.md](profiling.md) — Measured 3-host LAN and 6-host Tencent Cloud VPC + COS benchmark data backing these estimates
- [docs/design.md](design.md) — Replicated volatile RAM + S3 v4 SST architecture
- [docs/arch-comparison.md](arch-comparison.md) — Architectural trade-offs vs. WAS, Alibaba Pangu 2.0, and Facebook Tectonic
