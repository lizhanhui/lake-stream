# Cost Comparison: Lake Stream vs. Managed Cloud Kafka

> **Disclaimer:** The figures below are rough, order-of-magnitude monthly on-demand USD estimates (circa 2026 list prices) intended for architectural comparison rather than exact billing quotes. Actual costs vary by region, committed-use/reserved discounts, compression ratios, and operational overhead (self-hosted infrastructure figures exclude SRE/ops labor; managed offerings include patching, control-plane management, and vendor SLA).

---

## 1. Benchmark-Anchored Cloud Workloads

All estimates are anchored directly to two **30-minute 6-host Tencent Cloud VPC + Tencent COS `RF = 3` Kafka benchmarks** recorded in [docs/testing/profiling-kafka-throughput.md](testing/profiling-kafka-throughput.md):

| Dimension | **Workload A — High-Throughput `5 Gbps` (`v0.24.0`, Sec. 10.3)** | **Workload B — Compact `1.5 Gbps` (`e51fb1f`, Sec. 10.1)** |
|---|---|---|
| **Measured Sustained Throughput** | **`476.5 MB/s` Produce + `476.4 MB/s` Live Consume** (`122.0k rec/s`, `10 × 10 = 100` skewed partitions, `RF = 3`, multi-AZ, `compression=none`) | **`70.8 MB/s` Produce + `70.8 MB/s` Live Consume** (`72.5k rec/s`, `4 × 4 = 16` partitions, `RF = 3`, multi-AZ, `compression=none`) |
| **Measured Cloud Fleet** | **`4 × 4C15G`** (`5 Gbps` NICs, `40–50%` avg CPU, `4.8–5.8 GiB` peak EN RSS) + **`1 × 4C7.4G`** Mgr/MySQL (`2.2%` CPU) | **`4 × 2C7.4G`** (`1.5 Gbps` NICs, `~40%` avg CPU, `2.5–3.0 GiB` EN RSS) + **`1 × 4C7.4G`** Mgr/MySQL (`2.5%` CPU) |
| **Measured Latency (Lake Stream)** | Hot Produce `p50 1.7 ms` / `avg 4.2 ms`; Poll `p50 769 µs` / `p99 10.3 ms`; **E2E `p50 4.3 ms`**, `0` errors | Produce `p50 1.7 ms` / `p99 5.6 ms`; Poll `p50 650 µs` / `p99 2.0 ms`; **E2E `avg 3.3 ms` / `p99 6.7 ms`**, `0` errors |
| **Monthly Ingest Volume** | **`~1,235 TB/month`** (`~41.2 TB/day`, `1.2 PB/mo`) | **`~180 TB/month`** (`~6 TB/day`) |
| **7-Day Logical Retention** | **`288 TB` logical** (`41.2 TB` for 1-day) | **`42 TB` logical** (`6 TB` for 1-day) |
| **Traditional Kafka Storage (`RF = 3` SSD)** | `3 × 288 TB + ~20% headroom ≈` **`1,035 TB`** SSD (`~150 TB` for 1-day) | `3 × 42 TB + ~20% headroom ≈` **`150 TB`** SSD (`~24 TB` for 1-day) |
| **Lake Stream Storage (`RAM + S3/COS/OSS`)** | **1 copy** in object storage (`~144–288 TB` w/ LZ4/Zstd), `~22M` `PUT`s/mo at `64 MiB` extents (`~$30–$110/mo`), zero broker data disks | **1 copy** in object storage (`~25–42 TB` w/ LZ4/Zstd), `~1.8M` `PUT`s/mo at `~100 MiB` extents (`< $10/mo`), zero broker data disks |

---

## 2. Monthly Cost Comparison — Workload A (`476 MB/s` Sustained, `1.2 PB/mo` Ingest)

Anchored to the **`v0.24.0`** 30-minute `5 Gbps` skewed `10 × 10` cloud benchmark ([Section 10.3](testing/profiling-kafka-throughput.md#103-30-minute-5-gbps-cloud-kafka-benchmark--skewed-10--10-100-partitions-rf--3-storageclasss3-v0240)): **`288 TB` logical 7-day retention** (`41.2 TB` 1-day).

| Platform / Offering | Compute / Bandwidth | 7-Day Storage (`288 TB` logical) | Cross-AZ Replication Tax | **Est. Total (7-Day)** | **Est. Total (1-Day Only)** |
|---|---:|---:|---:|---:|---:|
| **Lake Stream on Tencent Cloud / Aliyun** (`4× 4C16G` EN+Broker + `4C8G` Mgr/MySQL + COS/OSS) | `~$700 – $900` | `~$2,500 – $5,800` (`COS/OSS`) | **`$0`** *(free intra-VPC)* | **`~$3,200 – $6,700`** | **`~$1,100 – $1,750`** |
| **Lake Stream on AWS EC2 + S3** (`4× 4C16G` + `4C8G` Mgr + S3 Std) | `~$750 – $950` | `~$3,200 – $6,500` (`S3 Std`) | **`~$49,400`** *(2,470 TB @ `$0.02/GB`)* | **`~$53,500 – $56,800`** *(or **`~$4.0k – $7.5k`** single-AZ + S3)* | `~$50,700` *(or **`~$1.3k – $2.0k`** single-AZ)* |
| **AWS MSK Provisioned** (`6× kafka.m7g.4xlarge`, EBS `gp3`) | `~$4,200 – $5,200` | `~$103,500` (`1,035 TB @ $0.10`) | `$0` *(waived inside MSK)* | **`~$108,000`** | `~$19,500` (`150 TB`) |
| **AWS MSK + Tiered Storage** (`1d EBS + 6d S3 Tiered`) | `~$4,200 – $5,200` | `~$15,000` EBS + `~$9,880` Tiered (`$0.04/GB`) | `$0` *(waived inside MSK)* | **`~$29,400`** | `~$19,500` |
| **AWS MSK Serverless** (`$0.10/GB` in, `$0.05/GB` out) | `~$185,000` *(usage)* | `~$28,800` (`288 TB @ $0.10`) | `$0` | **`~$214,000`** | `~$189,000` |
| **Tencent Cloud CKafka** (Pro Multi-AZ, `500–600 MB/s` tier) | `~$5,500 – $8,000` | `~$72,000 – $114,000` (`1,035 TB` CBS) | `$0` | **`~$77,500 – $122,000`** | `~$16,000 – $24,500` |
| **Alibaba Cloud ApsaraMQ Kafka** (Pro Multi-AZ, `500–600 MB/s`) | `~$6,000 – $9,000` | `~$103,500 – $145,000` (`1,035 TB` ESSD) | `$0` | **`~$109,500 – $154,000`** | `~$21,000 – $30,000` |
| **GCP Managed Service for Kafka** (`~96–128 vCPU / 384–512 GiB`) | `~$9,500 – $12,000` | `~$103,500` (`1,035 TB @ $0.10`) | `$0` *(internal)* | **`~$113,000 – $115,500`** | `~$24,500 – $27,000` |
| **Azure Event Hubs Dedicated** (`6–8 CU`, Kafka API) | `~$30,000 – $40,000` | `~$21,000 – $23,000` *(excess > 60–80 TB)* | `$0` | **`~$51,000 – $63,000`** | `~$30,000 – $40,000` |

---

## 3. Monthly Cost Comparison — Workload B (`70 MB/s` Sustained, `180 TB/mo` Ingest)

Anchored to the compact `1.5 Gbps` un-overloaded 30-minute benchmark ([Section 10.1](testing/profiling-kafka-throughput.md#101-un-overloaded-30-minute-run-15-gbps-nic-safe-bench_producers2-bench_pipeline96)): **`42 TB` logical 7-day retention** (`6 TB` 1-day).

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

## 4. Primary Economic Drivers

### 4.1 Storage Amplification (~20–30× Lower Storage Cost)
- **Traditional Kafka (`RF = 3` on block SSD):** Stores 3 full replicas on `~$0.10/GB/month` EBS/CBS/ESSD (`~$0.30` per logical GB/month before headroom). At `476 MB/s` with 7-day retention (`288 TB` logical → `~1.0 PB` provisioned SSD), block storage alone reaches **`$72k–$145k/month`** (**85–95%** of the managed Kafka bill).
- **Lake Stream (`RAM + S3/COS/OSS`):** Hot writes live in volatile RAM arenas and flush **1 compressed v4 SST copy** to object storage (`~$0.017–$0.023/GB/month`, or `~$0.01` per logical GB/month at 2:1 LZ4/Zstd compression). Even at `1.2 PB/month` ingest (`64 MiB` extents → `~22M` `PUT`s/month), object-store request fees stay under `~$110/month`, and total 7-day storage drops to **`$2.5k–$6.5k/month`**.
- **Longer retention amplifies the gap:** At 30-day retention (`1.2 PB` logical on Workload A), traditional Kafka SSD costs exceed `~$360k–$500k/month`, whereas Lake Stream stays around `~$11k–$26k/month` (and lower with S3/COS Intelligent-Tiering or Standard-IA lifecycle rules).

### 4.2 Rust Compute & NIC Density (~4–6× Fewer vCPUs)
- In [Section 10.3](testing/profiling-kafka-throughput.md#103-30-minute-5-gbps-cloud-kafka-benchmark--skewed-10--10-100-partitions-rf--3-storageclasss3-v0240), **only `16` data-plane vCPUs (`4 × 4C15G`)** saturated **5 Gbps full-duplex NICs** (`4.24–4.91 Gbps` RX and `4.06–5.10 Gbps` TX per EN) to sustain **`476.5 MB/s` Produce + `476.4 MB/s` Live Consume (`952.9 MB/s` logical Kafka I/O)** at **`40–50%` average CPU** — yielding **`~30 MB/s` of `RF = 3` S3 Produce + Consume per data-plane vCPU** with `lake-broker` holding `28–68 MiB` RSS and `mgr.cloud` at **`2.2%` CPU** (`stream-manager` `17.1 MiB` RSS, `0` SM errors).
- Even at `~475 MB/s`, compute stays around **`~$700–$950/month`** on-demand (compared to `~$4.2k–$12k/month` for equivalent managed Kafka broker fleets), and drops to `~$400–$550/month` on 1-year reserved or spot instances using `IsolateMode::Panic` + `SIGTERM` S3 drain.
- **Elastic memory footprint for skewed topics:** With `cache_extents = 4`, `max_extent_capacity = 64 MiB`, and `flushed_cache_ttl_secs = 30`, 50 idle partitions consumed negligible RSS alongside 20 hot partitions (`4.8–5.8 GiB` peak RSS across 75 replicas/EN, reclaiming down to **`49–366 MiB`** once idle).

### 4.3 Cloud Cross-AZ Network Pricing (China Clouds vs. AWS / GCP / Azure)
- **Tencent Cloud & Alibaba Cloud (`$0` intra-VPC cross-AZ traffic):**
  - Cross-AZ `RF = 3` replication incurs zero transfer fee, making Lake Stream **`~12–25×` cheaper** than CKafka / ApsaraMQ / MSK Provisioned at `476 MB/s` (`~$3.2k–$6.7k` vs. `$77.5k–$154k/mo` for 7-day retention) and **`~5–9×` cheaper** than AWS MSK + Tiered Storage (`~$29.4k/mo`), while delivering **`1.7 ms` p50 Produce** and **`4.3 ms` p50 E2E** with multi-AZ RAM replication.
- **AWS / GCP / Azure (`~$0.02/GB` cross-AZ transfer for self-hosted VMs):**
  - Replicating `1,235 TB/month` across AZs on self-hosted EC2/GCE VMs generates `2 × 1,235 TB = 2,470 TB/month` of inter-AZ traffic (`~$49,400/month`), which managed services like MSK waive internally.
  - On clouds with steep cross-AZ VM transfer fees, Lake Stream deployments preserve the **`~15×` cost advantage** (`~$4.0k–$7.5k/mo` at `476 MB/s`) by running **single-AZ `RF = 2` (or `RF = 3`) + fast S3 flush** (zero cross-AZ VM transfer; S3 provides multi-AZ durability within seconds) or pairing with low-latency single-AZ object tiers such as S3 Express One Zone.

---

## 5. Related Documents

- [docs/testing/profiling-kafka-throughput.md](testing/profiling-kafka-throughput.md) — Measured 3-host LAN and 6-host Tencent Cloud VPC + COS benchmark data backing these estimates (Sections 10.1 & 10.3)
- [docs/design.md](design.md) — Replicated volatile RAM + S3 v4 SST architecture
- [docs/arch-comparison.md](arch-comparison.md) — Architectural trade-offs vs. WAS, Alibaba Pangu 2.0, and Facebook Tectonic
