# 测试样本

DOCX 是独立生成的 OOXML 样本；XLSX/PPTX 由 office_oxide 创建，验证核心提取其生成的完整 Office 包。PDF 是含实际文本流和 xref 的最小 PDF。scan.pdf 是空白页，用于验证无需启动 OCR 即可识别空白页。english-mixed.pdf 含一页文字层和一页图像扫描文字，用于验证仅扫描页调用 Hayro 渲染与 OCR。

XLS 由 SheetJS 写出 BIFF8；PPT 是 CFB 容器内的 Unicode 文本记录；encrypted.docx 是包含加密标记的 CFB 测试容器。

word97.doc 来自 Apache POI test-data/document/simple.doc（Apache-2.0），沿用旧解析器中已有样本。其余均为合成测试数据，不能代表复杂排版文档全部通过。

`office97.doc`、`office97.xls`、`office97.ppt` 是由本项目合成的标准 DOCX/XLSX/PPTX 经 LibreOffice 导出成 Office 97 二进制格式，包含中文正文、表格、Excel SUM 公式及缓存值 200、PPT 演讲备注。当前 office_oxide 的旧 XLS 文本输出保留缓存值，但不显示公式。用于真实核心接口和模型链路验证，无用户数据。LibreOffice 仅用于生成测试样本，不是运行依赖。

`formula.xlsx` 是手写的最小 XLSX：工作表“Budget”的 A1=120、B1=80，C1 为公式 `SUM(A1:B1)*2`、缓存值 400，用于验证读取时输出格子坐标和公式。
