// Fictional document shared by the reader and the offline question examples.
const demo = (() => {
  const number = '10/2024/NQ-HĐND';
  const authority = 'HĐND tỉnh Minh An';
  const levels = ['Nhà trẻ', 'Mẫu giáo bán trú', 'Mẫu giáo không bán trú', 'Trung học cơ sở'];
  const areas = ['Thành thị', 'Nông thôn', 'Miền núi'];
  const rates = [
    [120000, 80000, 40000],
    [180000, 120000, 60000],
    [120000, 80000, 40000],
    [60000, 40000, 20000],
  ];
  const amount = (row, col) => rates[row][col].toLocaleString('vi-VN');
  const articles = [
    {
      id: 'scope',
      label: 'Điều 1',
      title: 'Phạm vi điều chỉnh',
      text: 'Văn bản này quy định mức thu học phí đối với các cơ sở giáo dục công lập trên địa bàn tỉnh Minh An.',
    },
    {
      id: 'region',
      label: 'Điều 2',
      title: 'Địa bàn áp dụng',
      text: 'Địa bàn được chia thành ba khu vực gồm thành thị, nông thôn và miền núi. Mức thu cho từng khu vực được quy định tại Phụ lục I.',
    },
    {
      id: 'payment',
      label: 'Điều 3',
      title: 'Phương thức thu',
      text: 'Học phí được tính bằng đồng Việt Nam cho mỗi học sinh và thu theo tháng.',
    },
  ];
  const appendix = { id: 'fees', label: 'Phụ lục I', title: 'Mức thu học phí theo cấp học và địa bàn' };
  const sections = [...articles, appendix];
  const examples = [
    'Học phí mẫu giáo bán trú ở khu vực thành thị là bao nhiêu?',
    'So sánh học phí nhà trẻ giữa các khu vực.',
    'Học phí THCS ở miền núi là bao nhiêu?',
    'Nghị quyết áp dụng cho đối tượng nào?',
    'Điều 2 quy định những khu vực nào?',
    'Học phí được thu theo tháng hay theo năm?',
  ];
  const normalize = (text) =>
    text
      .toLowerCase()
      .normalize('NFD')
      .replace(/\p{M}/gu, '')
      .replaceAll('đ', 'd')
      .replace(/[^a-z0-9]+/g, ' ')
      .trim();
  const cellQuestion = (row, col) =>
    'Học phí ' + levels[row].toLowerCase() + ' ở ' + areas[col].toLowerCase() + ' là bao nhiêu?';

  function answer(question, context = {}) {
    const text = normalize(question).replace(/\bthcs\b/g, 'trung hoc co so');
    const unsupported = {
      message:
        'Bản mẫu chỉ có dữ liệu về mức học phí, địa bàn và cách thu. Bạn có thể thử một câu hỏi dưới đây.',
      suggestions: examples.slice(0, 3),
    };
    const article = text.match(/\bdieu (\d+)\b/);
    const topic = article
      ? articles[Number(article[1]) - 1]
      : /pham vi|doi tuong|ap dung cho/.test(text)
        ? articles[0]
        : /dia ban|nhung khu vuc|may khu vuc/.test(text)
          ? articles[1]
          : /phuong thuc|cach thu|ky thu|don vi tinh|thu theo/.test(text)
            ? articles[2]
            : null;
    if (topic) return { message: topic.text, refs: [topic.id], suggestions: [examples[0]] };
    if (article || /mien giam|mien hoc phi|ho tro|hoc bong|nam hoc/.test(text)) return unsupported;

    const row = levels.findIndex((name) => text.includes(normalize(name)));
    const cols = areas.flatMap((name, i) => (text.includes(normalize(name)) ? [i] : []));
    const compare = /so sanh|cac khu vuc|ca ba|tat ca/.test(text);
    const followUp =
      /^(con |o |tai |so sanh|the )/.test(text) || areas.some((name) => text === normalize(name));
    const level = row >= 0 ? row : followUp && !text.includes('mau giao') ? context.row : undefined;
    if (level === undefined) {
      if (!cols.length && !/hoc phi|mau giao/.test(text)) return unsupported;
      return {
        message: 'Bạn muốn tra cứu cấp học nào?',
        suggestions: levels.map((name, i) =>
          cols.length
            ? cellQuestion(i, cols[0])
            : 'So sánh học phí ' + name.toLowerCase() + ' giữa các khu vực.',
        ),
      };
    }
    if (!cols.length && !compare && followUp && context.cols?.length === 1) cols.push(context.cols[0]);
    if (!cols.length && !compare)
      return {
        message: 'Bạn muốn xem mức thu cho khu vực nào?',
        row: level,
        suggestions: areas.map((_, i) => cellQuestion(level, i)),
      };
    const selected = cols.length ? cols : areas.map((_, i) => i);
    const refs = ['fees', 'region'];
    const name = levels[level].toLowerCase();
    if (selected.length > 1)
      return {
        row: level,
        cols: selected,
        refs,
        message: 'Học phí ' + name + ' tính theo đồng/học sinh/tháng.',
        suggestions: [examples[5]],
      };
    const col = selected[0];
    return {
      row: level,
      cols: selected,
      refs,
      amount: amount(level, col),
      message:
        'Đây là mức thu mỗi tháng cho một học sinh ' +
        name +
        ' tại khu vực ' +
        areas[col].toLowerCase() +
        '.',
      suggestions: ['Còn ở khu vực ' + areas[(col + 1) % areas.length].toLowerCase() + ' thì sao?'],
    };
  }
  return {
    number,
    authority,
    levels,
    areas,
    amount,
    articles,
    appendix,
    sections,
    examples,
    cellQuestion,
    answer,
  };
})();
if (typeof module !== 'undefined') module.exports = demo;
