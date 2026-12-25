# RAG Office · Phòng đọc

Mở [index.html](index.html) bằng trình duyệt để đọc văn bản và đối chiếu câu trả lời. Có thể mở trực tiếp từ máy, không cần cài thư viện hay khởi động dịch vụ.

![Phòng đọc trên máy tính](previews/reader.png)

Trên điện thoại, chuyển giữa [Trợ lý](previews/mobile.png) và [Văn bản](previews/mobile-document.png). Chọn trích dẫn để mở đúng vị trí trong tài liệu.

## Thử tra cứu

1. Bấm **Bảng 01** để xem ô 180.000 đồng trong phụ lục. Chọn **Điều 2** để đọc phần giải thích địa bàn.
2. Nhập “Còn ở nông thôn?” để tiếp tục với cùng cấp học. Nhấn Enter để gửi, Shift + Enter để xuống dòng.
3. Hỏi “So sánh học phí nhà trẻ giữa các khu vực”. Bấm một dòng để xem đúng ô, hoặc chọn trích dẫn bảng để xem cả ba mức thu.
4. Bấm trực tiếp một ô số liệu trong văn bản để xem câu trả lời tương ứng. Dùng dấu trang để lưu vị trí đó rồi mở lại qua **Đã lưu**.
5. Dùng mục lục và nút chuyển trang để đi giữa nghị quyết và phụ lục. Nhấn tỷ lệ phần trăm để đặt lại cỡ chữ.

## Phạm vi

- Văn bản, địa danh, cơ quan và mức thu đều là dữ liệu giả lập. [demo.js](demo.js) xử lý câu hỏi bằng từ khóa trong phạm vi bảng học phí và ba điều khoản minh họa. Câu trả lời không có giá trị tra cứu pháp lý.
- Module hoạt động ngoại tuyến. Không gọi mô hình, API, pipeline hay cơ sở dữ liệu của dự án.
- Lịch sử giữ tối đa 50 câu hỏi trong bộ nhớ và mất khi tải lại trang. Trình duyệt lưu vị trí đánh dấu bằng `localStorage` nếu cho phép. Khi bộ nhớ này bị chặn, dấu trang chỉ tồn tại trong phiên.
- Phông chữ Inter, Lora và biểu tượng Lucide nằm trong [assets](assets/) kèm giấy phép.

## Kiểm thử

Chạy `node --test rag-ui/demo.test.cjs` từ thư mục gốc với Node.js 18 trở lên để kiểm tra các ô bảng, câu hỏi tiếp nối, so sánh và trích dẫn. Node.js chỉ cần cho kiểm thử.
