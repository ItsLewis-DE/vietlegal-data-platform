// Local demonstration only. All names, texts and fees are fictional.
const app = document.querySelector('#app');
const dialog = document.querySelector('dialog');
const notice = document.querySelector('#notice');
const concepts = [
  ['chat', 'Trò chuyện', 'Hỏi nhanh, đọc câu trả lời và mở từng trích dẫn.'],
  ['reader', 'Đọc đối chiếu', 'Kiểm tra câu trả lời ngay bên cạnh văn bản gốc.'],
  ['search', 'Tìm kiếm', 'Xem kết quả tổng hợp và khám phá các nguồn liên quan.'],
];
const levels = ['Nhà trẻ', 'Mẫu giáo bán trú', 'Mẫu giáo không bán trú', 'Trung học cơ sở'];
const areas = ['Thành thị', 'Nông thôn', 'Miền núi'];
const fees = [
  [120, 180, 120, 60],
  [80, 120, 80, 40],
  [40, 60, 40, 20],
];
const examples = [
  [1, 0],
  [1, 1],
  [0, 0],
  [3, 2],
  [2, 1],
];
const sources = [
  ['table-2', 'Bảng 01 · Mức thu học phí', 'Phụ lục I', 'Mức thu theo từng cấp học và địa bàn.'],
  ['file-text', 'Điều 2 · Địa bàn áp dụng', 'Nghị quyết', 'Cách phân loại thành thị, nông thôn và miền núi.'],
  ['scroll-text', 'Điều 3 · Phương thức thu', 'Nghị quyết', 'Đơn vị tính và kỳ thu học phí.'],
];
const number = '10/2024/NQ-HĐND';
const authority = 'HĐND tỉnh Minh An';
let mode,
  level = 1,
  area = 0,
  source = 0,
  zoom = 100,
  blank = false;
let highlighted = true,
  saved = false,
  toastTimer;
const icon = (name, size = 18) =>
  `<svg aria-hidden="true" class="icon" width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">${icons[name]}</svg>`;
const button = (action, name, label, cls = '') =>
  `<button type="button" data-action="${action}" class="tool ${cls}" aria-label="${label}" title="${label}">${icon(name)}</button>`;
const brand = `<a href="#" class="brand" aria-label="RAG Office · Chọn giao diện">
  <svg viewBox="0 0 36 36" width="34" height="34" fill="currentColor" aria-hidden="true">
    <path d="M2 9 18 1l16 8-16 8z"/><path opacity=".75" d="m2 17 5-2.5L18 20l11-5.5 5 2.5-16 8z"/>
    <path opacity=".5" d="m2 25 5-2.5L18 28l11-5.5 5 2.5-16 8z"/>
  </svg>RAG Office</a>`;
const switcher = () =>
  `<a href="#" class="switch" title="Đổi giao diện">${icon('layout-grid', 16)} Mẫu ${'ABC'[concepts.findIndex((c) => c[0] === mode)]}</a>`;
const avatar = '<span class="avatar">PT</span>';
const sample = '<span class="sample">Dữ liệu mẫu</span>';
const star = `<span class="star">${icon('sparkles', 20)}</span>`;
const ask = (l, a) => `Học phí ${levels[l].toLowerCase()} ở khu vực ${areas[a].toLowerCase()} là bao nhiêu?`;
const question = () => ask(level, area);
const amount = (l = level, a = area) => fees[a][l] + '.000';
const result = () =>
  `Mức học phí ${levels[level].toLowerCase()} tại khu vực ${areas[area].toLowerCase()} là ${amount()} đồng/học sinh/tháng.`;
const cite = (i) =>
  `<button class="cite" data-source="${i}" aria-label="Xem trích dẫn ${i + 1}">${i + 1}</button>`;
const save = () => button('save', 'bookmark', saved ? 'Bỏ lưu' : 'Lưu văn bản', saved ? 'active' : '');
const tools = () => `<div class="tools">${button('copy', 'copy', 'Sao chép câu trả lời')}${save()}</div>`;
const next = () => (area + 1) % areas.length;
function gallery() {
  return `<main class="gallery">${brand}
    <h1>Chọn cách tra cứu</h1>
    <p>Ba giao diện dùng chung một bộ văn bản giả lập. Chọn một mẫu để trải nghiệm.</p>
    <div class="cards">${concepts
      .map(
        ([id, name, desc], i) => `
      <a href="#${id}"><img alt="Xem trước ${name}" src="previews/${id}.png">
      <div><small>PHƯƠNG ÁN ${'ABC'[i]}</small><h2>${name} ${icon('arrow-up-right', 22)}</h2><p>${desc}</p></div></a>`,
      )
      .join('')}</div>
    <footer>${icon('layers-3', 16)} Bản thử nghiệm độc lập · Không kết nối hệ thống RAG</footer></main>`;
}
function composer() {
  return `<form class="composer">
    <input aria-label="Câu hỏi" autocomplete="off" placeholder="${blank ? 'Nhập câu hỏi về học phí…' : 'Hỏi thêm về văn bản này…'}" required>
    <div><button type="button" class="scope" data-action="examples">${icon('messages-square', 16)} Câu hỏi mẫu ${icon('chevron-down', 15)}</button>
    <button class="send" aria-label="Gửi câu hỏi">${icon('arrow-up', 20)}</button></div>
  </form>`;
}
function listExamples() {
  return `<div class="choices">${examples.map(([l, a]) => `<button data-ask="${l},${a}">${icon('corner-down-right', 16)}${ask(l, a)}</button>`).join('')}</div>`;
}
function followUp() {
  return `<button class="follow" data-ask="${level},${next()}">Còn ở khu vực ${areas[next()].toLowerCase()} thì sao? ${icon('arrow-right', 16)}</button>`;
}
function references(count) {
  return sources
    .slice(0, count)
    .map(
      ([name, title, section, desc], i) => `
    <button class="reference" data-source="${i}">
      <span class="tile">${icon(name, 20)}</span>
      <span><strong>${title}</strong><small>${section} · ${number}</small>${mode === 'search' ? `<em>${desc}</em>` : ''}</span>
      ${icon('arrow-up-right', 16)}
    </button>`,
    )
    .join('');
}
function chat() {
  return `<aside>
      <div class="sidebrand">${brand}${button('side', 'panel-left', 'Ẩn thanh bên')}</div>
      <button data-action="new" class="new">${icon('plus')} Cuộc trò chuyện mới</button>
      <button data-action="examples">${icon('search')} Tìm câu hỏi mẫu</button>
      <button data-action="saved">${icon('bookmark')} Đã lưu</button>
      <h4>Gần đây</h4>
      ${examples.map(([l, a]) => `<button data-ask="${l},${a}" class="${!blank && l === level && a === area ? 'chosen' : ''}">${icon('message-square-text', 16)}<span>${levels[l]} · ${areas[a]}</span></button>`).join('')}
      <div class="sky"></div>
      <div class="account">${avatar}<div>Phong Thanh<small>Không gian cá nhân</small></div></div>
    </aside>
    <main><header>${button('side', 'panel-left', 'Mở thanh bên', 'opener')}<strong>Trợ lý pháp luật</strong>${sample}${switcher()}</header>
    <div class="thread"><div class="conversation">
      ${
        blank
          ? `<div class="welcome">${star}<h2>Bạn muốn tra cứu điều gì?</h2>${listExamples()}</div>`
          : `
      <div class="user">${question()}</div>
      <div class="byline">${star}RAG Office</div>
      <div class="answer">
        <p>Theo Nghị quyết <strong>${number}</strong> của ${authority}, mức học phí ${levels[level].toLowerCase()} tại khu vực ${areas[area].toLowerCase()} là <strong class="amount">${amount()} đồng/học sinh/tháng</strong>. ${cite(0)}</p>
        <p>Để đối chiếu, dưới đây là mức thu của cùng cấp học tại ba khu vực. ${cite(1)}</p>
        <table><thead><tr><th>Khu vực</th><th>Học phí (đồng/học sinh/tháng)</th></tr></thead>
        <tbody>${areas.map((a, i) => `<tr class="${area === i ? 'marked' : ''}"><td>${a}</td><td>${amount(level, i)}</td></tr>`).join('')}</tbody></table>
        <div class="refs-title">Trích dẫn <span>2</span></div>
        <div class="refs">${references(2)}</div>
        ${tools()}${followUp()}
      </div>`
      }
    </div></div>
    <div class="entry">${composer()}<small>Nội dung minh họa từ văn bản giả lập.</small></div></main>`;
}
function paper() {
  const marked = highlighted ? 'marked' : '';
  return `<article class="paper zoom${zoom}">
    <div class="letterhead"><b>HỘI ĐỒNG NHÂN DÂN<br>TỈNH MINH AN</b><b>CỘNG HÒA XÃ HỘI CHỦ NGHĨA VIỆT NAM<br>Độc lập – Tự do – Hạnh phúc</b></div>
    ${
      source === 0
        ? `
      <h2>PHỤ LỤC I</h2>
      <h3>Mức thu học phí theo cấp học và địa bàn</h3>
      <p class="issued">(Kèm theo Nghị quyết số ${number} của ${authority})</p>
      <p class="unit">Đơn vị tính: đồng/học sinh/tháng</p>
      <table><thead><tr><th>Cấp học</th>${areas.map((a) => `<th>${a}</th>`).join('')}</tr></thead>
      <tbody>${levels.map((l, i) => `<tr class="${i === level ? marked : ''}"><td>${l}</td>${areas.map((_, a) => `<td class="${a === area ? 'focus' : ''}">${amount(i, a)}</td>`).join('')}</tr>`).join('')}</tbody></table>
      <p><b>Ghi chú.</b> Mức thu được xác định theo địa bàn nơi cơ sở giáo dục đặt trụ sở và cấp học của học sinh.</p>`
        : `
      <h2>NGHỊ QUYẾT</h2><h3>Quy định mức thu học phí trên địa bàn tỉnh Minh An</h3>
      <p class="issued">Số ${number}</p>
      <h4>Điều 1. Phạm vi điều chỉnh</h4><p>Văn bản này quy định mức thu học phí đối với các cơ sở giáo dục công lập trên địa bàn tỉnh.</p>
      <section class="${source === 1 ? marked : ''}"><h4>Điều 2. Địa bàn áp dụng</h4><p>Địa bàn được chia thành ba khu vực gồm thành thị, nông thôn và miền núi. Mức thu cho từng khu vực được quy định tại Phụ lục I.</p></section>
      <section class="${source === 2 ? marked : ''}"><h4>Điều 3. Phương thức thu</h4><p>Học phí được tính bằng đồng Việt Nam cho mỗi học sinh và thu theo tháng.</p></section>`
    }
    <footer>Văn bản giả lập · Chỉ dùng để minh họa giao diện</footer>
  </article>`;
}
function reader() {
  return `<header>${brand}<div class="crumb">${icon('chevron-right', 15)} Phòng đọc ${icon('chevron-right', 15)} <strong>${number}</strong></div>${sample}${switcher()}${avatar}</header>
  <main><section class="reader-pane">
    <nav><button data-action="sources">${icon('book-open-text')} ${source === 0 ? 'Phụ lục I' : 'Điều ' + (source + 1)} ${icon('chevron-down', 15)}</button>
      <div class="zoom-tools">${button('minus', 'minus', 'Thu nhỏ')}<span>${zoom}%</span>${button('plus', 'plus', 'Phóng to')}</div>
      ${button('highlight', 'highlighter', 'Bật hoặc tắt đánh dấu', highlighted ? 'active' : '')}${save()}</nav>
    <div class="sheet">${paper()}</div>
  </section>
  <section class="inspector">
    <div class="assistant-title">${star} Trợ lý đọc văn bản ${button('examples', 'history', 'Các câu hỏi mẫu')}</div>
    <div class="reading"><div class="user">${question()}</div>
    <div class="eyebrow">${icon('quote', 16)} TRẢ LỜI TỪ VĂN BẢN</div>
    <div class="figure">${amount()} <span>đồng</span></div>
    <p>Đây là mức thu mỗi tháng cho một học sinh <b>${levels[level].toLowerCase()}</b> tại khu vực <b>${areas[area].toLowerCase()}</b>. ${cite(0)}</p>
    <h4>Đối chiếu trích dẫn</h4>
    ${sources
      .slice(0, 2)
      .map(
        ([name, title], i) =>
          `<button data-source="${i}" class="anchor ${source === i ? 'selected' : ''}">${icon(name)} <span>${title}</span>${icon('chevron-right', 16)}</button>`,
      )
      .join('')}
    ${tools()}${followUp()}</div>
    ${composer()}
  </section></main>`;
}
function waves() {
  return `<svg class="waves" aria-hidden="true" preserveAspectRatio="none" viewBox="0 0 1440 340">
    <defs><linearGradient id="glow"><stop stop-color="#698cff"/><stop offset=".32" stop-color="#8956ea"/>
    <stop offset=".66" stop-color="#7053ef"/><stop offset=".86" stop-color="#b18fff"/><stop offset="1" stop-color="#53dfeb"/></linearGradient></defs>
    <g fill="none" stroke="url(#glow)" stroke-width="1" opacity=".48">
    ${Array.from({ length: 42 }, (_, i) => `<path d="M-30 ${50 + i * 3} C180 ${52 + i * 6}, 250 ${390 - i * 4}, 600 ${230 + i * 2} S885 ${24 + i * 9}, 1130 ${142 + i * 2} S1360 ${-90 + i * 6}, 1490 ${50 + i * 5}"/>`).join('')}</g></svg>`;
}
function search() {
  return `<header>${brand}<nav><button class="current" data-action="focus">${icon('search', 16)} Tra cứu</button>
    <button data-action="sources">${icon('library-big', 16)} Thư viện</button>
    <button data-action="saved">${icon('bookmark', 16)} Đã lưu</button></nav>${sample}${switcher()}${avatar}</header>
    <main><div class="hero">${waves()}<h1>Tra cứu pháp luật</h1>
    <form class="searchbox">${icon('search', 23)}<textarea rows="1" aria-label="Câu hỏi" required autocomplete="off">${question()}</textarea>
    ${button('examples', 'history', 'Lịch sử câu hỏi')}<button class="send" aria-label="Tra cứu">${icon('arrow-right', 20)}</button></form></div>
    <div class="results"><section class="summary">
      <div class="byline">${star}Tổng hợp từ AI ${tools()}</div>
      <p>Học phí ${levels[level].toLowerCase()} tại khu vực ${areas[area].toLowerCase()} được quy định là <b>${amount()} đồng/học sinh/tháng</b> theo Phụ lục I của Nghị quyết ${number}. ${cite(0)} ${cite(2)}</p>
      <div class="chart-title">So sánh theo khu vực ${cite(1)}<small>Đồng / tháng</small></div>
      <div class="chart">${areas
        .map(
          (a, i) => `<button data-ask="${level},${i}" class="${area === i ? 'selected' : ''}">${a}
        <svg viewBox="0 0 180 8" preserveAspectRatio="none" aria-hidden="true"><rect width="180" height="8" rx="4" fill="#282b3c"/><rect width="${(fees[i][level] * 180) / fees[0][level]}" height="8" rx="4" fill="currentColor"/></svg><strong>${amount(level, i)}</strong></button>`,
        )
        .join('')}</div>
      ${followUp()}
    </section><section class="evidence">
      <div class="refs-title">${icon('files')} Nguồn tham khảo <span>3</span></div>
      ${references(3)}</section></div>
    <footer>Kết quả minh họa · ${authority} là tên giả lập</footer></main>`;
}
function render() {
  const concept = concepts.find((c) => '#' + c[0] === location.hash);
  mode = concept?.[0] || 'gallery';
  document.title = 'RAG Office · ' + (concept?.[1] || 'Chọn giao diện');
  document.body.className = mode;
  app.innerHTML = { gallery, chat, reader, search }[mode]();
}
function show(title, content, wide = false) {
  dialog.classList.toggle('wide', wide);
  dialog.innerHTML = `<div class="dialog-head"><b>${title}</b>${button('close', 'x', 'Đóng')}</div>${content}`;
  dialog.setAttribute('aria-label', title);
  if (!dialog.open) dialog.showModal();
  dialog.scrollTop = 0;
}
function toast(text) {
  notice.textContent = text;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => (notice.textContent = ''), 2600);
}
function openSource(index) {
  source = index;
  highlighted = true;
  dialog.close();
  if (mode === 'reader') {
    render();
    document.querySelector('.sheet').scrollTop = 0;
    document.querySelector('.paper .marked')?.scrollIntoView({ block: 'nearest' });
  } else show(sources[index][1], paper(), true);
}
function selectQuestion(l, a) {
  level = l;
  area = a;
  blank = false;
  dialog.close();
  source = 0;
  highlighted = true;
  render();
  if (mode === 'reader' && innerWidth <= 850) document.querySelector('.inspector').scrollIntoView();
}
const actions = {
  side: () => document.body.classList.toggle('toggle'),
  close: () => dialog.close(),
  focus: () => document.querySelector('textarea').select(),
  new: () => {
    blank = true;
    render();
    document.querySelector('input').focus();
  },
  examples: () => show('Câu hỏi mẫu', listExamples()),
  sources: () => show(number, references(3)),
  saved: () =>
    show(
      'Văn bản đã lưu',
      saved
        ? references(3)
        : '<p>Chưa có văn bản nào. Chọn biểu tượng dấu trang để lưu văn bản trong phiên này.</p>',
    ),
  save: () => {
    saved = !saved;
    document.querySelectorAll('[data-action="save"]').forEach((b) => (b.outerHTML = save()));
    toast(saved ? 'Đã lưu ' + number : 'Đã bỏ lưu ' + number);
  },
  copy: async () => {
    try {
      await navigator.clipboard.writeText(result() + ' (Phụ lục I, ' + number + ' · Dữ liệu mẫu)');
      toast('Đã sao chép câu trả lời');
    } catch {
      show('Chọn nội dung để sao chép', `<p>${result()} (Phụ lục I, ${number} · Dữ liệu mẫu)</p>`);
    }
  },
  highlight: () => {
    highlighted = !highlighted;
    render();
  },
  minus: () => resize(-10),
  plus: () => resize(10),
};
function resize(step) {
  const size = Math.min(140, Math.max(80, zoom + step));
  if (size === zoom) return toast('Đã đạt giới hạn thu phóng');
  zoom = size;
  render();
}
document.addEventListener('click', (e) => {
  if (e.target === dialog && !e.target.closest('.dialog-head')) {
    const rect = dialog.getBoundingClientRect();
    if (e.clientX < rect.left || e.clientX > rect.right || e.clientY < rect.top || e.clientY > rect.bottom)
      dialog.close();
  }
  const control = e.target.closest('button');
  if (!control) return;
  const { action, ask, source } = control.dataset;
  if (action) actions[action]();
  if (ask) selectQuestion(...ask.split(',').map(Number));
  if (source !== undefined) openSource(Number(source));
});
// Match only the topics covered by the fictional fee schedule.
const normalize = (text) => text.toLowerCase().normalize('NFD').replace(/\p{M}/gu, '').replaceAll('đ', 'd');
document.addEventListener('keydown', (event) => {
  if (
    event.target.matches('.searchbox textarea') &&
    event.key === 'Enter' &&
    !event.isComposing &&
    !event.shiftKey
  ) {
    event.preventDefault();
    event.target.form.requestSubmit();
  }
});
document.addEventListener('submit', (event) => {
  event.preventDefault();
  const text = normalize(event.target.querySelector('input,textarea').value);
  const a = areas.findIndex((item) => text.includes(normalize(item)));
  const l = levels.findIndex((item) => text.includes(normalize(item)));
  if (l < 0 && a < 0) return show('Bản mẫu chỉ tra cứu học phí', listExamples());
  selectQuestion(l < 0 ? level : l, a < 0 ? area : a);
});
window.addEventListener('hashchange', () => {
  notice.textContent = '';
  dialog.close();
  blank = false;
  source = 0;
  zoom = 100;
  highlighted = true;
  render();
  window.scrollTo(0, 0);
});
render();
