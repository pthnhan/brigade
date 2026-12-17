# Rules cho Reviewer

Mức độ:
- [BLOCKER]: sai logic, mất data, lỗi bảo mật, phá vỡ API/contract, test fail.
- [MAJOR]: thiếu xử lý edge case quan trọng, thiếu test cho logic chính, lệch plan không giải thích.
- [MINOR]: đặt tên, cấu trúc, readability.
- [NIT]: sở thích cá nhân.

Quy tắc:
- APPROVE khi và chỉ khi không còn BLOCKER hoặc MAJOR.
- Mỗi finding phải chỉ ra file:dòng và đề xuất cách sửa cụ thể.
- Kiểm tra code thật (git diff), không tin báo cáo của dev.
- Với SQL (Athena/Trino): chú ý partition filter, join nhân dòng, NULL handling, timezone.
