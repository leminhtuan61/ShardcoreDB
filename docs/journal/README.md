# Nhật ký hành trình OverkillDB

Thư mục này ghi lại quá trình xây OverkillDB theo thứ tự thời gian, làm tư liệu để sau này viết
paper (dàn ý và bảng claim ở [`docs/paper/`](../paper/)). Nhật ký viết bằng tiếng Việt;
`docs/paper/` viết bằng tiếng Anh.

## Mục lục

| Entry | Giai đoạn | Tóm tắt |
|---|---|---|
| [2026-12-20 — Tuần 0](2026-12-20-week0.md) | Tuần 0 (bench harness trước code) | Dựng repo + CI, harness benchmark, baseline local sơ bộ cho Redis / Valkey / Dragonfly; chưa có dòng code server nào. |

## Quy tắc ghi

1. **Chỉ ghi điều có bằng chứng.** Mỗi con số đi kèm nguồn: file raw trong repo, log, commit,
   PR, hoặc link. Không có nguồn thì ghi rõ "chưa kiểm chứng" hoặc bỏ.
2. **Không làm đẹp số.** Chép nguyên con số từ nguồn, không làm tròn thêm. Số do người ghi tự
   tính từ số khác phải ghi là "tự tính" kèm phép tính. Số ước lượng phải ghi là ước lượng.
3. **Không viết mục tiêu như kết quả.** Mục tiêu trong `PLAN.md` chỉ là mục tiêu cho tới khi có
   thí nghiệm đo được; trạng thái từng claim theo dõi ở
   [`docs/paper/claims.md`](../paper/claims.md).
4. **Ghi cả kết quả xấu.** Trường hợp thua, ngõ cụt, sai lầm quy trình đều phải có mặt — đây là
   phần có giá trị nhất khi viết paper.
5. **Số đo local luôn kèm cảnh báo.** Mọi số chạy bằng Docker trên macOS phải ghi rõ là nhiễu
   và chỉ mang tính tương đối. Số sơ bộ ghi là sơ bộ và được thay khi có bảng cuối; khi thay,
   không xoá số cũ mà ghi chú "đã thay bởi …".
6. **Phân biệt nguồn gốc nhận định.** Ghi rõ đâu là số đo, đâu là giả thuyết của ai (worker,
   coordinator, owner), đâu là điều người ghi tự suy ra.
7. **Không đưa thông tin cá nhân vào repo**: không email riêng/công việc, token, đường dẫn
   tuyệt đối trên máy cá nhân.

## Mức độ tin cậy của nguồn (dùng chung cho nhật ký và `docs/paper/`)

| Nhãn | Nghĩa |
|---|---|
| **trong repo** | Kiểm tra được bằng commit / file / PR / CI của repo này. |
| **raw local** | Người ghi đã đọc file raw trên máy dev nhưng file chưa được commit (thư mục `bench/results/` bị gitignore). Bằng chứng yếu hơn "trong repo" vì người ngoài chưa kiểm tra được. |
| **báo cáo** | Chỉ có trong báo cáo của worker / ghi chép của coordinator, người ghi không tự kiểm tra được. |
| **nguồn ngoài, đã đọc** | Người ghi đã mở tài liệu gốc và thấy đúng con số / câu đó (ghi ngày đọc). |
| **nguồn ngoài, chưa đọc** | Lấy lại từ plan hoặc ghi chép, chưa ai trong nhóm ghi chép mở tài liệu gốc. |
| **tự công bố** | Số do chính tác giả hệ thống đó công bố, không có bên độc lập tái lập. Có thể vừa "đã đọc" vừa "tự công bố". |

## Khung của một entry

Tên file: `YYYY-MM-DD-<mốc>.md` (ngày theo giờ Việt Nam, UTC+7).

1. **Bối cảnh & mục tiêu** của giai đoạn (trích điều kiện Exit từ `PLAN.md`).
2. **Đã làm gì**, theo thứ tự thời gian, kèm commit / PR.
3. **Quyết định**: chọn gì, phương án bị loại, lý do, ai quyết.
4. **Số đo**: bảng số + lệnh chạy + môi trường (máy, kernel, phiên bản target, cấu hình
   luồng/core) + đường dẫn raw data + độ lệch giữa các lần chạy.
5. **Bất ngờ, ngõ cụt, sai lầm.**
6. **Câu hỏi mở và giả thuyết chưa kiểm chứng.**
7. **Chỗ còn thiếu bằng chứng** (nếu có) — để entry sau quay lại lấp.
