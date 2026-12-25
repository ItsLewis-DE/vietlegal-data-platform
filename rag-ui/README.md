# RAG Office · Ba mẫu giao diện

Mở [index.html](index.html) trên trình duyệt và chọn A, B hoặc C. Bấm tên RAG Office hoặc nút tên mẫu ở góc trên để quay lại. Không cần cài thư viện hay chạy dịch vụ.

| Mẫu | Cách thử | Ảnh chụp |
| --- | --- | --- |
| A · Trò chuyện | Chọn câu hỏi gần đây, mở thẻ trích dẫn và thử câu hỏi tiếp theo. | [Xem ảnh](previews/chat.png) |
| B · Đọc đối chiếu | Chuyển giữa bảng và Điều 2, phóng to trang hoặc tắt đánh dấu. | [Xem ảnh](previews/reader.png) |
| C · Tìm kiếm | Đổi khu vực trên biểu đồ và mở từng nguồn bên phải. | [Xem ảnh](previews/search.png) |

Tất cả số liệu, cơ quan và văn bản đều là dữ liệu giả lập để so sánh giao diện. Ô hỏi chỉ khớp từ khóa với bảng học phí trong `app.js`. Thử nhập “Nhà trẻ ở miền núi” rồi “Còn nông thôn?”. Dấu trang chỉ tồn tại trong bộ nhớ của trang.

Module hoạt động độc lập, không đọc dữ liệu dự án, không gửi yêu cầu đến API và không gọi mô hình. Tài nguyên cục bộ trong `assets/` gồm font Inter, Lora và biểu tượng Lucide kèm giấy phép tương ứng.
