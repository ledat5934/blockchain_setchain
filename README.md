# Setchain vs Baseline Demo

Mô phỏng nhẹ (3–4 nút BFT logic) để so sánh:

1. **Baseline**: Blockchain truyền thống yêu cầu thứ tự toàn phần từng giao dịch.
2. **Setchain Vanilla**: Epoch chứa tập giao dịch (unordered), giảm chi phí sắp thứ tự.
3. **Setchain Compresschain**: Thêm nén batch để giảm dữ liệu trên ledger.
4. **Setchain Hashchain**: Chỉ ghi giá trị băm đại diện, dữ liệu chi tiết lưu ở lớp data-availability.

Code sử dụng Python thuần (không phụ thuộc thư viện ngoài chuẩn) nên có thể chạy ngay.

## Cấu trúc

```
setchain-demo/
├── demo.py        # Trình mô phỏng + CLI
└── README.md      # Tài liệu này
```

## Yêu cầu môi trường

- Python 3.9+ (đã thử trên Windows 10).  
- Không cần Docker; demo chạy trong một process duy nhất và giả lập 4 nút logic.

## Cách chạy CLI

```powershell
cd setchain-demo
python demo.py
```

Các tham số quan trọng (có thể truyền qua CLI):

| Tham số | Ý nghĩa | Giá trị mặc định |
|---------|---------|------------------|
| `--transactions` | Tổng số giao dịch mô phỏng | 1200 |
| `--arrival-rate` | Tốc độ gửi tx (Poisson) | 80 tx/s |
| `--block-size` / `--block-time` | Ngưỡng đóng block baseline | 60 tx / 1.5 s |
| `--epoch-size` / `--epoch-time` | Ngưỡng đóng epoch Setchain | 120 tx / 2 s |
| `--consensus-delay` | Độ trễ đồng thuận (4 nút BFT) | 0.35 s |

Ví dụ tuỳ chỉnh:

```powershell
python demo.py --transactions 2000 --arrival-rate 100 --block-size 80 --epoch-size 160
```

## Kết quả

Chương trình in thống kê cho từng kiến trúc:

- Số block/epoch đã commit.
- Tổng thời gian mô phỏng và throughput (tx/s).
- Độ trễ trung bình, P95 và tối đa.

Ví dụ rút gọn:

```
=== Baseline Total-Order Chain ===
Blocks committed : 25
Total transactions : 1200
Total simulated time (s) : 17.90
Throughput (tx/s) : 67.04
Avg latency (s) : 0.82
...
```

Phần cuối báo cáo cấu hình đạt throughput cao nhất trong lần chạy đó. Bạn có thể ghi lại bảng số liệu để đưa vào chương Demo (Chương~4) của báo cáo chính.

## Hướng mở rộng

- Ghi kết quả ra CSV để vẽ biểu đồ.
- Điều chỉnh mô hình chi phí để phù hợp với số liệu benchmark thực.
- Tích hợp thêm mô phỏng lỗi hoặc data-availability cho Hashchain.

## Giao diện web cục bộ (có mô phỏng trực quan)

Demo đi kèm một giao diện cho phép nhập tham số và xem dòng thời gian (timeline) của từng batch/epoch, hiển thị trạng thái của từng validator theo các pha proposal → prevote → precommit → commit.

1. Cài phụ thuộc:

    ```powershell
    pip install flask
    ```

2. Chạy server:

    ```powershell
    cd setchain-demo
    python web_app.py
    ```

3. Mở `http://127.0.0.1:5000` → nhập tham số, chọn mô hình và nhấn **Mô phỏng**.  
   - Hộp “Legend” giải thích màu tương ứng với trạng thái node.  
   - Timeline hiển thị từng sự kiện (thời điểm, độ dài, mô tả) cùng sơ đồ các node (hình tròn) để bạn trình chiếu hoặc chụp ảnh minh họa trong báo cáo.

Chúc bạn chạy demo thuận lợi! Nếu cần tích hợp vào báo cáo LaTeX, hãy trích dẫn `setchain-demo/demo.py` (CLI) hoặc `setchain-demo/web_app.py` (UI) và mô tả cấu hình chạy.

