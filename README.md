# Đề tài 05 – Hệ thống xử lý tệp bất đồng bộ (Async File Processing System)

- **Sinh viên:** Hoàng Trang Hiên
- **MSSV:** `dtc245200494`
- **Lớp:** CNTT K23C – Phát triển ứng dụng phân tán
- **Công nghệ:** .NET 10 (ASP.NET Core Minimal API, Worker Service `BackgroundService`, gRPC HTTP/2), RabbitMQ (`RabbitMQ.Client` v7), SQLite (WAL mode), SkiaSharp, Docker Compose

---

## 1. Mô tả & Kiến trúc hệ thống

Hệ thống cho phép người dùng tải lên hoặc đăng ký tệp cần xử lý (nén `.zip`, tạo ảnh thu nhỏ `thumbnail`, chuyển đổi định dạng `convert`, phân tích & tính mã băm `analyze`). Thay vì xử lý đồng bộ gây nghẽn HTTP, `File.Api` lưu tệp vào `File Storage`, khởi tạo job ở trạng thái `Pending` trong `Database`, đẩy thông điệp vào hàng đợi **RabbitMQ** và trả ngay **`202 Accepted`**. Các `Processing.Worker` chạy nền nhận việc từ hàng đợi, xử lý tệp thật, lưu kết quả vào `File Storage` và cập nhật trạng thái (`Pending` → `Processing` → `Completed` / `Failed`) vào `Database`.

```mermaid
flowchart LR
    Client["Client (Web UI / HTTP / gRPC CLI)"]
    API["File.Api (:5005 REST, :5205 gRPC)"]
    MQ["RabbitMQ (fileprocessing.jobs + DLQ)"]
    W1["Processing.Worker (W1, W2, ...)"]
    DB[("SQLite Database (WAL)")]
    FS[("File Storage (uploads/ & results/)")]

    Client -->|"REST POST /files, POST /jobs, GET ..."| API
    Client -.->|"gRPC GetJobStatus / WatchJobProgress"| API
    API -->|"BasicPublishAsync (Persistent=true)"| MQ
    MQ -->|"Deliver (prefetch=1, autoAck=false)"| W1
    API -->|"Ghi/Doc metadata Files & Jobs"| DB
    W1 -->|"Cap nhat Pending -> Processing -> Completed/Failed"| DB
    API -->|"Luu tep goc / Tai ket qua"| FS
    W1 -->|"Doc tep goc & ghi tep ket qua"| FS
```

### Luồng xử lý bất đồng bộ (Sequence Diagram)

```mermaid
sequenceDiagram
    participant C as Client
    participant API as File.Api (:5005 / :5205)
    participant FS as File Storage
    participant DB as SQLite Database
    participant MQ as RabbitMQ
    participant W as Processing.Worker

    C->>API: 1. POST /files (multipart hoặc JSON)
    API->>FS: Lưu tệp gốc vào storage/uploads/
    API->>DB: INSERT bảng Files (kèm SHA-256, kích thước)
    API-->>C: 201 Created (fileId)

    C->>API: 2. POST /jobs (fileId, operation, priority)
    API->>API: Validate đầu vào (fileId, operation, priority 1..3)
    API->>DB: INSERT bảng Jobs (status = Pending)
    API->>MQ: BasicPublishAsync (durable queue, Persistent = true)
    API-->>C: 202 Accepted + Location: /jobs/{id} + resultUrl

    MQ->>W: 3. Deliver thông điệp (prefetch = 1, autoAck = false)
    W->>DB: UPDATE Jobs SET Status = Processing, WorkerName = W1
    W->>FS: Đọc tệp gốc, xử lý (zip / thumbnail / convert / analyze), lưu vào storage/results/
    W->>DB: UPDATE Jobs SET Status = Completed, ResultPath, ResultSizeBytes
    W->>MQ: BasicAckAsync (chỉ ack sau khi lưu File Storage + DB thành công)

    C->>API: 4. GET /jobs/{id} (hoặc gRPC WatchJobProgress)
    API->>DB: SELECT Job
    API-->>C: 200 OK (Status = Completed, ResultUrl)

    C->>API: 5. GET /files/{id}/result
    API->>FS: Đọc tệp kết quả
    API-->>C: 200 OK (tải tệp đã xử lý)
```

---

## 2. Tinh tuý kế thừa từ Bài 5 (gRPC) & Bài 6 (RabbitMQ + Worker)

| Nguồn | Kỹ thuật đã áp dụng vào Đề tài 05 |
|---|---|
| **Bài 6 – Tách rời thời gian & HTTP 202** | `POST /jobs` chỉ lưu `Pending` + đẩy RabbitMQ và trả ngay `HTTP 202 Accepted` kèm `Location` và `resultUrl`, không chặn luồng HTTP khi xử lý tệp nặng. |
| **Bài 6 – Tin cậy hàng đợi (*At-least-once*)** | Hàng đợi `fileprocessing.jobs` khai báo `durable: true`, thông điệp `Persistent = true`, `autoAck: false`, chỉ gọi `BasicAckAsync` sau khi lưu tệp kết quả và cập nhật DB thành công. |
| **Bài 6 – Chia tải công bằng (BT2)** | Đặt `BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false)` ngay sau `QueueDeclareAsync` và trước `BasicConsumeAsync`, giúp nhiều worker (`W1`, `W2`, `W3`) chia đều job không trùng lặp. |
| **Bài 6 – Validate đầu vào & chống tin độc (BT1, PT1)** | Kiểm tra chặt `fileId`, `operation`, `priority (1..3)`, kích thước thumbnail ngay tại `File.Api` (`400 Bad Request`). Ở Worker, lỗi tạm thời gọi `BasicNackAsync(requeue: true)` để thử lại (`GIAO LAI`), còn JSON hỏng hoặc lỗi nghiệp vụ vĩnh viễn gọi `BasicNackAsync(requeue: false)` chuyển sang **Dead-Letter Queue (`fileprocessing.jobs.dlq`)** để không bao giờ kẹt `Unacked`. |
| **Bài 6 – Tự động phục hồi & Lũy đẳng** | Bật `AutomaticRecoveryEnabled = true` (`10s`) và kiểm tra idempotency theo `JobId` trong SQLite trước khi xử lý lại thông điệp `Redelivered`. |
| **Bài 5 – gRPC HTTP/2, Server Streaming & 3 cơ chế chống treo** | `File.Api` mở song song cổng gRPC HTTP/2 (`:5205`, `Protos/file_monitor.proto`) cung cấp Unary `GetJobStatus`, `GetSystemSummary` và **Server Streaming `WatchJobProgress`** theo dõi trực tiếp tiến trình `Pending → Processing → Completed/Failed`. `FileMonitor.GrpcClient` minh họa đủ 3 cơ chế chống treo: mã lỗi `RpcException` (`NotFound`/`InvalidArgument`), `DeadlineExceeded`, và hủy bằng `CancellationToken` (`Cancelled`). |

---

## 3. Cấu trúc dự án

```text
DE-05-He-thong-xu-ly-tiep-bat-dong-b/
├── AsyncFileProcessingSystem.slnx
├── docker-compose.yml                         # Khởi chạy RabbitMQ (5672 / 15672)
├── requests.http                              # Bộ 14 kịch bản kiểm thử REST API
├── README.md
└── src/
    ├── FileProcessing.Contracts/              # Hợp đồng dữ liệu dùng chung + gRPC .proto
    │   ├── ApiModels.cs
    │   ├── FileProcessingJobMessage.cs
    │   ├── JobStatuses.cs
    │   ├── MessagingNames.cs
    │   ├── OperationTypes.cs
    │   └── Protos/file_monitor.proto
    ├── FileProcessing.Data/                   # Tầng SQLite (WAL mode) & LocalFileStorage
    │   ├── Entities.cs
    │   ├── FileProcessingDatabase.cs
    │   ├── LocalFileStorage.cs
    │   └── StorageOptions.cs
    ├── File.Api/                              # ASP.NET Core REST (:5005) + gRPC (:5205) + Web UI (/ui)
    │   ├── Program.cs
    │   ├── appsettings.json
    │   ├── Services/RabbitMqJobPublisher.cs
    │   ├── Services/FileMonitorGrpcService.cs
    │   └── wwwroot/index.html
    ├── Processing.Worker/                     # Worker Service (BackgroundService) xử lý tệp nền
    │   ├── Program.cs
    │   ├── appsettings.json
    │   ├── FileJobWorker.cs
    │   └── FileProcessorEngine.cs
    └── FileMonitor.GrpcClient/                # Console Client gRPC (Unary, Server Streaming, 3 cơ chế chống treo)
        └── Program.cs
```

---

## 4. Các loại xử lý tệp hỗ trợ (`operation`)

| `operation` | Mô tả xử lý thực tế | Kết quả đầu ra (`storage/results/`) |
|---|---|---|
| `compress` | Nén tệp gốc cùng tệp `processing-info.json` bằng `ZipArchive` | `{tenTep}.zip` (`application/zip`) |
| `thumbnail` | Tạo ảnh thu nhỏ giữ tỉ lệ khung hình bằng SkiaSharp (mặc định `256x256`, tùy chọn `thumbnailWidth`/`thumbnailHeight`) | `{tenTep}_thumb_{w}x{h}.png` (`image/png`) |
| `convert` | Chuyển đổi định dạng: ảnh (`png`/`jpg`/`webp`), `.csv` → `.json`, `.txt`/`.md`/`.log` → `.html` hoặc `.json` | Tệp theo định dạng đích (`targetFormat`) |
| `analyze` | Tính mã băm `SHA-256` & `MD5`, kích thước ảnh hoặc thống kê dòng/từ văn bản | `{tenTep}_analysis.json` (`application/json`) |

---

## 5. Đặc tả API tối thiểu & Mở rộng

| Phương thức & Đường dẫn | Chức năng | Mã phản hồi chính |
|---|---|---|
| `POST /files` | Tải tệp thật (`multipart/form-data`, trường `file`) hoặc đăng ký tệp (`application/json` với `fileName` + `textContent`/`contentBase64`) | `201 Created`, `400 Bad Request` |
| `POST /jobs` | Tạo job trạng thái `Pending` và đẩy vào hàng đợi RabbitMQ | `202 Accepted`, `400`, `404`, `503` |
| `GET /jobs/{id}` | Tra cứu trạng thái chi tiết của 1 job (`Pending`, `Processing`, `Completed`, `Failed`, worker, số lần thử, đường dẫn kết quả, lỗi) | `200 OK`, `404 Not Found` |
| `GET /jobs` | Tra cứu danh sách toàn bộ job (hỗ trợ lọc `?status=&fileId=&operation=`) | `200 OK`, `400 Bad Request` |
| `GET /files/{id}/result` | Tải tệp kết quả đã xử lý (hỗ trợ `?jobId=...`, mặc định lấy job `Completed` mới nhất của tệp) | `200 OK` (file), `409 Conflict` (đang xử lý), `422` (lỗi), `404` |
| `GET /` & `GET /ui` | Thông tin dịch vụ + thống kê tổng quan & Giao diện Web Dashboard trực quan | `200 OK` |
| `GET /files`, `GET /files/{id}` | Tra cứu danh sách và thông tin tệp đã đăng ký | `200 OK`, `404` |

---

## 6. Hướng dẫn cài đặt và chạy hệ thống

### Bước 1 – Khởi chạy RabbitMQ
```bash
docker compose up -d
# Hoặc chạy trực tiếp:
# docker run --name fileprocessing-rabbitmq --rm -p 5672:5672 -p 15672:15672 rabbitmq:3-management
```
Trang quản trị RabbitMQ: `http://localhost:15672` (`guest` / `guest`).

### Bước 2 – Build toàn bộ solution
```bash
dotnet build AsyncFileProcessingSystem.slnx
```

### Bước 3 – Chạy `File.Api` (Terminal 1)
```bash
dotnet run --project src/File.Api
```
- REST API: `http://localhost:5005`
- Web Dashboard trực quan: `http://localhost:5005/ui`
- gRPC Endpoint (HTTP/2): `http://localhost:5205`

### Bước 4 – Chạy một hoặc nhiều `Processing.Worker` (Terminal 2, Terminal 3)
```bash
# Worker 1
WORKER_NAME=W1 WORKER_DELAY_SECONDS=2 dotnet run --project src/Processing.Worker

# Worker 2 (tùy chọn để thử nghiệm competing consumers với prefetch = 1)
WORKER_NAME=W2 WORKER_DELAY_SECONDS=2 dotnet run --project src/Processing.Worker
```

### Bước 5 – Chạy `FileMonitor.GrpcClient` (Terminal 4 – tùy chọn)
```bash
# Kiểm thử Unary GetSystemSummary + 3 cơ chế chống treo (NotFound, DeadlineExceeded, Cancelled)
dotnet run --project src/FileMonitor.GrpcClient -- demo

# Theo dõi tiến độ 1 job theo thời gian thực qua gRPC Server Streaming
dotnet run --project src/FileMonitor.GrpcClient -- watch <JOB_ID>
```

### Bước 6 – Kiểm thử nhanh bằng `curl` hoặc `requests.http`
```bash
# 1. Tải tệp lên (multipart hoặc JSON)
curl -X POST http://localhost:5005/files \
  -H "Content-Type: application/json" \
  -d '{"fileName":"demo.csv","textContent":"id,name\n1,Hien\n2,An"}'

# 2. Tạo job chuyển đổi CSV -> JSON (thay <FILE_ID>)
curl -X POST http://localhost:5005/jobs \
  -H "Content-Type: application/json" \
  -d '{"fileId":"<FILE_ID>","operation":"convert","targetFormat":"json","priority":2}'

# 3. Tra cứu trạng thái job (thay <JOB_ID>)
curl http://localhost:5005/jobs/<JOB_ID>

# 4. Tải kết quả sau khi Completed
curl -O -J "http://localhost:5005/files/<FILE_ID>/result"
```

---

## 7. Kết quả kiểm thử End-to-End đã xác minh

Hệ thống đã được kiểm thử thực tế với **RabbitMQ thật**, **SQLite thật**, `File.Api`, **2 Worker song song (`W1`, `W2`)** và `FileMonitor.GrpcClient`:

- **Biên dịch:** `dotnet build AsyncFileProcessingSystem.slnx` → **0 Warning(s), 0 Error(s)**.
- **Upload & Validation:** `POST /files` (JSON + `multipart/form-data` PNG `400x300`) trả `201 Created`; gửi `operation` sai hoặc `priority = 9` trả `400 Bad Request` ngay tại API.
- **Chia tải 2 Worker (`prefetch = 1`):** 6 job được chia đều `W1` (3 job) và `W2` (3 job), không trùng lặp:
  - `compress` (`bao-cao.txt`) → `bao-cao.zip` (chứa tệp gốc + `processing-info.json`) → `Completed`.
  - `convert` (`students.csv` → `json`) → `students.json` (2 dòng hợp lệ) → `Completed`.
  - `thumbnail` (`sample.png` `400x300` → max `128x128`) → `sample_thumb_128x128.png` (`128x96`) → `Completed`.
  - `convert` (`sample.png` → `webp`) → `sample.webp` (`2372 B`) → `Completed`.
  - `analyze` có `simulateTransientFailure: true` → lần 1 `nack(requeue=true)`, lần 2 `GIAO LAI` → `Completed` (`attemptCount = 2`, kèm SHA-256 & số từ).
  - `thumbnail` trên tệp `.txt` → `Failed` với thông báo lỗi rõ ràng, `GET /files/{id}/result` trả `422`, tin lỗi chuyển sang **`fileprocessing.jobs.dlq` (`Ready = 1`)**, hàng đợi chính **`fileprocessing.jobs` về `Ready = 0, Unacked = 0`**.
- **gRPC (`:5205`):** `WatchJobProgress` stream trực tiếp `Pending → Processing (W2, lan thu #2) → Completed`; kiểm thử 3 cơ chế chống treo bắt đúng `NotFound`, `DeadlineExceeded`, `Cancelled`.
