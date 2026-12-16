# CFPB-Complaints

# PHÂN TÍCH XU HƯỚNG KÊNH GỬI KHIẾU NẠI TÀI CHÍNH THEO THỜI GIAN BẰNG PYSPARK (2012 – 2025)

Giảng viên hướng dẫn: TS. Thái Hồng Danh
Sinh viên thực hiện: Phan Thị Phương Thảo 

**Tổng quan & Quy mô dữ liệu**
• Nguồn dữ liệu: Consumer Complaints Database do Cục Bảo vệ Tài chính Người tiêu dùng Hoa Kỳ (CFPB) công bố (complaints.csv – dung lượng 5,5 GB, gồm 19.427.053 bản ghi giai đoạn 2012–2025).
• Lưu ý lưu trữ: Do giới hạn dung lượng của GitHub (< 100MB/file), repository chỉ đính kèm bộ dữ liệu mẫu (mau_1thang.csv – 43MB và mau_1000_dong.csv – 301KB). Dữ liệu gốc 5,5 GB được tải trực tiếp từ trang chủ CFPB theo hướng dẫn bên dưới.

**Kiến trúc & Kỹ thuật thực hiện**
• Công nghệ: Apache Spark (Local Mode), PySpark DataFrame API, Pandas, Matplotlib trên môi trường Ubuntu Linux.
• Kỹ thuật Big Data nổi bật:
	• Làm sạch dữ liệu đa lớp trên tập dữ liệu > 19,4 triệu dòng (giữ lại 99,99% dữ liệu sạch: 19.424.496 bản ghi).
	• Áp dụng Window Function (Window.partitionBy) tính tỷ trọng cơ cấu kênh gửi qua các năm và kiểm chứng độ lệch MAE so với mốc Baseline năm 2012.
	• Sử dụng Crosstab phân tích ma trận chéo giữa kênh gửi và kết quả phản hồi của định chế tài chính.
	• Thực nghiệm tối ưu hiệu năng truy vấn bằng cơ chế Cache (MEMORY_AND_DISK), giúp giảm thời gian truy vấn từ 52,90s xuống 2,27s (giảm 95,7%).
	• Xuất dữ liệu tổng hợp dạng Parquet (phân vùng theo năm) và CSV.
• BFF4030_DoAn_K234141677_job.py: Script PySpark xử lý toàn bộ dữ liệu gốc 5,5 GB qua lệnh spark-submit.
• du_lieu/: Chứa tệp mẫu mau_1thang.csv và mau_1000_dong.csv.
• ket_qua/ & Báo cáo PDF: Các bảng kết quả xuất ra (CSV/Parquet) và toàn văn báo cáo nghiên cứu.
