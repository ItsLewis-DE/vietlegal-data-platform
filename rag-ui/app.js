'use strict';
const { number, authority, levels, areas, amount, articles, sections, examples } = demo;
const $ = (selector) => document.querySelector(selector);
const dialog = $('dialog');
const icon = (name, size = 18) =>
  `<svg aria-hidden="true" class="icon" width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">${icons[name]}</svg>`;
const button = (action, name, label) =>
  `<button type="button" data-action="${action}" class="tool" aria-label="${label}" title="${label}">${icon(name)}</button>`;
const section = (id) => sections.find((item) => item.id === id);
const title = (id) =>
  id === 'fees' ? 'Bảng 01 · Mức thu học phí' : section(id).label + ' · ' + section(id).title;
const locationKey = ({ id, row, cols }) => [id, row, ...(cols || [])].join('/');
const storageKey = 'rag-office.reader.bookmarks.v1';
const recent = [];
let current,
  position,
  zoom = 100,
  highlighted = true,
  toastTimer;
let bookmarks = [];
try {
  const saved = JSON.parse(localStorage.getItem(storageKey) || '[]');
  bookmarks = saved
    .filter(
      ({ id, row, cols }) =>
        section(id) &&
        (row === undefined ||
          (id === 'fees' &&
            Number.isInteger(row) &&
            levels[row] &&
            Array.isArray(cols) &&
            cols.length > 0 &&
            cols.every((i) => Number.isInteger(i) && areas[i]))),
    )
    .map(({ id, row, cols }) => ({ id, row, cols }));
} catch {
  /* Storage may be unavailable for file URLs. */
}

$('#app').innerHTML = `
  <header>
    <h1 class="brand"><svg viewBox="0 0 36 36" width="34" height="34" fill="currentColor" aria-hidden="true">
      <path d="M2 9 18 1l16 8-16 8z"/><path opacity=".75" d="m2 17 5-2.5L18 20l11-5.5 5 2.5-16 8z"/>
      <path opacity=".5" d="m2 25 5-2.5L18 28l11-5.5 5 2.5-16 8z"/>
    </svg>RAG Office</h1>
    <div class="crumb">${icon('chevron-right', 15)} Phòng đọc ${icon('chevron-right', 15)} <strong>${number}</strong></div>
    <span class="sample">Dữ liệu mẫu</span>
    <button data-action="saved" class="saved" aria-label="Vị trí đã lưu">${icon('book-marked', 17)}<span>Đã lưu</span><b id="count"></b></button>
  </header>
  <div class="tabs" role="group" aria-label="Chế độ xem">
    <button data-pane="document">${icon('book-open-text', 16)} Văn bản</button>
    <button data-pane="assistant">${icon('sparkles', 16)} Trợ lý</button>
  </div>
  <main>
    <section class="reader-pane" aria-label="Văn bản mẫu">
      <nav aria-label="Công cụ đọc">
        <button class="toc" data-action="contents" aria-label="Mục lục">${icon('book-open-text')}<span></span>${icon('chevron-down', 15)}</button>
        <div class="zoom-tools">${button('minus', 'minus', 'Thu nhỏ')}<button data-action="reset" title="Khôi phục cỡ chữ" aria-label="Khôi phục cỡ chữ"></button>${button('plus', 'plus', 'Phóng to')}</div>
        ${button('highlight', 'highlighter', 'Đánh dấu bằng chứng')}${button('bookmark', 'bookmark', 'Lưu vị trí')}
      </nav>
      <div class="sheet" tabindex="0" aria-label="Nội dung văn bản"><article class="paper"></article></div>
      <div class="pager">${button('prev', 'chevron-left', 'Trang trước')}<span></span>${button('next', 'chevron-right', 'Trang sau')}</div>
    </section>
    <section class="inspector" aria-label="Hỏi đáp">
      <div class="assistant-title">${icon('sparkles', 21)} Trợ lý đọc văn bản
        ${button('history', 'history', 'Lịch sử câu hỏi')}${button('new', 'plus', 'Hỏi câu mới')}</div>
      <div class="reading" aria-live="polite"></div>
      <form class="composer">
        <textarea rows="1" maxlength="500" required aria-label="Câu hỏi" placeholder="Hỏi thêm về văn bản này…" autocomplete="off"></textarea>
        <div><button type="button" class="scope" data-action="examples">${icon('messages-square', 16)} Câu hỏi mẫu ${icon('chevron-down', 15)}</button>
          <button class="send" aria-label="Gửi câu hỏi">${icon('arrow-up', 20)}</button></div>
      </form>
    </section>
  </main>`;
const paper = $('.paper');
const reading = $('.reading');
const input = $('textarea');
function toast(text) {
  $('#notice').textContent = text;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => ($('#notice').textContent = ''), 2400);
}
function setPane(pane) {
  document.body.dataset.pane = pane;
  document
    .querySelectorAll('.tabs button')
    .forEach((el) => el.setAttribute('aria-pressed', el.dataset.pane === pane));
}
function modal(title, content) {
  dialog.innerHTML = `<div class="dialog-head"><b id="dialog-title">${title}</b>${button('close', 'x', 'Đóng')}</div>${content}`;
  dialog.setAttribute('aria-labelledby', 'dialog-title');
  dialog.showModal();
  dialog.scrollTop = 0;
}
function feeTable() {
  return `<h2>PHỤ LỤC I</h2><h3>${demo.appendix.title}</h3>
    <p class="issued">(Kèm theo Nghị quyết số ${number} của ${authority})</p>
    <p class="unit">Đơn vị tính: đồng/học sinh/tháng</p>
    <table aria-label="Bảng 01 · Mức thu học phí">
      <thead><tr><th scope="col">Cấp học</th>${areas.map((a) => `<th scope="col">${a}</th>`).join('')}</tr></thead>
      <tbody>${levels
        .map(
          (level, r) => `<tr class="${position.row === r ? 'evidence' : ''}">
        <th scope="row">${level}</th>${areas
          .map(
            (area, c) => `
        <td class="${position.row === r && position.cols?.includes(c) ? 'focus' : ''}"><button data-cell="${r},${c}" title="Tra cứu mức thu này" aria-label="${level}, ${area}, ${amount(r, c)} đồng">${amount(r, c)}</button></td>`,
          )
          .join('')}</tr>`,
        )
        .join('')}</tbody></table>
    <p><b>Ghi chú.</b> Mức thu được xác định theo địa bàn nơi cơ sở giáo dục đặt trụ sở và cấp học của học sinh.</p>`;
}
function resolution() {
  return `<h2>NGHỊ QUYẾT</h2><h3>Quy định mức thu học phí trên địa bàn tỉnh Minh An</h3>
    <p class="issued">Số ${number}</p>
    ${articles.map((item) => `<section class="${position.id === item.id ? 'evidence' : ''}"><h4>${item.label}. ${item.title}</h4><p>${item.text}</p></section>`).join('')}`;
}
function reveal() {
  const target = paper.querySelector('.evidence .focus,section.evidence');
  target?.scrollIntoView({ block: 'nearest', inline: 'nearest' });
}
function resize(value) {
  paper.classList.remove('zoom' + zoom);
  zoom = value;
  paper.classList.add('zoom' + zoom);
  $('[data-action="reset"]').textContent = zoom + '%';
  $('[data-action="minus"]').disabled = zoom === 80;
  $('[data-action="plus"]').disabled = zoom === 140;
  reveal();
}
function updateBookmarks() {
  const active = bookmarks.some((item) => locationKey(item) === locationKey(position));
  const toggle = $('[data-action="bookmark"]');
  toggle.setAttribute('aria-pressed', active);
  toggle.title = active ? 'Bỏ lưu vị trí' : 'Lưu vị trí';
  $('#count').textContent = bookmarks.length;
}
function showLocation(target) {
  position = target;
  const fees = target.id === 'fees';
  $('.toc span').textContent = section(target.id).label;
  $('.pager span').textContent = 'Trang ' + (fees ? 2 : 1) + ' / 2';
  $('[data-action="prev"]').disabled = !fees;
  $('[data-action="next"]').disabled = fees;
  paper.innerHTML = `<div class="letterhead"><b>HỘI ĐỒNG NHÂN DÂN<br>TỈNH MINH AN</b><b>CỘNG HÒA XÃ HỘI CHỦ NGHĨA VIỆT NAM<br>Độc lập – Tự do – Hạnh phúc</b></div>
    ${fees ? feeTable() : resolution()}<footer>Văn bản giả lập · Chỉ dùng để minh họa giao diện</footer>`;
  $('.sheet').scrollTop = 0;
  paper.scrollLeft = 0;
  paper.classList.toggle('highlight', highlighted);
  $('[data-action="highlight"]').setAttribute('aria-pressed', highlighted);
  reading.querySelectorAll('.anchor').forEach((el) => {
    el.setAttribute('aria-current', locationKey(citation(el.dataset.source)) === locationKey(target));
  });
  resize(zoom);
  updateBookmarks();
}
function citation(id) {
  return id === 'fees' && current?.row !== undefined && current.cols
    ? { id, row: current.row, cols: current.cols }
    : { id };
}
function openLocation(target) {
  dialog.close();
  setPane('document');
  highlighted = true;
  showLocation(target);
}
function bookmarkLabel(item) {
  return item.row === undefined
    ? title(item.id)
    : levels[item.row] + ' · ' + item.cols.map((i) => areas[i]).join(', ');
}
function toggleBookmark() {
  const index = bookmarks.findIndex((item) => locationKey(item) === locationKey(position));
  if (index < 0) bookmarks.unshift(position);
  else bookmarks.splice(index, 1);
  updateBookmarks();
  try {
    localStorage.setItem(storageKey, JSON.stringify(bookmarks));
    toast(index < 0 ? 'Đã lưu vị trí' : 'Đã bỏ lưu vị trí');
  } catch {
    toast('Dấu trang chỉ có hiệu lực trong phiên này.');
  }
}
function choices(items) {
  return items
    .map(
      (text, i) =>
        `<button class="follow" data-suggestion="${i}">${text} ${icon('arrow-right', 16)}</button>`,
    )
    .join('');
}
function answerText() {
  const details =
    current.cols?.length > 1
      ? current.cols.map((i) => areas[i] + ' – ' + amount(current.row, i) + ' đồng').join(', ')
      : '';
  const body = current.amount ? current.amount + ' đồng. ' + current.message : current.message;
  return [body, details, current.refs.map(title).join(' · '), number + ' (dữ liệu mẫu)']
    .filter(Boolean)
    .join('\n');
}
function showAnswer(answer) {
  current = answer;
  dialog.close();
  setPane('assistant');
  const { refs = [], cols = [], row } = answer;
  const comparison =
    cols.length > 1
      ? `<div class="comparison">${cols
          .map(
            (col) => `
    <button data-column="${col}"><span>${areas[col]}</span><b>${amount(row, col)}</b></button>`,
          )
          .join('')}</div>`
      : '';
  reading.innerHTML = `<div class="user"></div>
    <div class="eyebrow">${icon('quote', 16)} ${refs.length ? 'TRẢ LỜI TỪ VĂN BẢN' : 'TRỢ LÝ ĐỌC VĂN BẢN'}</div>
    ${answer.amount ? `<div class="figure">${answer.amount} <span>đồng</span></div>` : ''}
    <p>${answer.message} ${refs.map((id, i) => `<button class="cite" data-source="${id}" aria-label="Trích dẫn ${i + 1}">${i + 1}</button>`).join(' ')}</p>
    ${comparison}
    ${
      refs.length
        ? `<h4>Đối chiếu trích dẫn</h4>
      ${refs.map((id) => `<button class="anchor" data-source="${id}">${icon(id === 'fees' ? 'table-2' : 'file-text')}<span>${title(id)}</span>${icon('chevron-right', 16)}</button>`).join('')}
      <button class="copy" data-action="copy">${icon('copy', 15)} Sao chép câu trả lời</button>`
        : ''
    }
    ${choices(answer.suggestions)}`;
  // User text stays out of the HTML templates.
  $('.user').textContent = answer.question;
  reading.scrollTop = 0;
  highlighted = refs.length > 0;
  showLocation(highlighted ? citation(refs[0]) : position);
}
function ask(question) {
  if (!question.trim()) return;
  const answer = { question, ...demo.answer(question, current) };
  recent.unshift(answer);
  if (recent.length > 50) recent.pop();
  showAnswer(answer);
}
function list(title, items, attr) {
  modal(
    title,
    `<div class="choices">${items.map((_, i) => `<button data-${attr}="${i}">${icon('chevron-right', 16)}<span></span></button>`).join('')}</div>`,
  );
  dialog.querySelectorAll('.choices span').forEach((node, i) => (node.textContent = items[i]));
}
const actions = {
  close: () => dialog.close(),
  saved: () =>
    bookmarks.length
      ? list('Vị trí đã lưu', bookmarks.map(bookmarkLabel), 'saved')
      : modal(
          'Vị trí đã lưu',
          '<p>Chọn biểu tượng dấu trang trên thanh công cụ đọc để lưu điều khoản hoặc ô bảng.</p>',
        ),
  contents: () =>
    list(
      'Mục lục · ' + number,
      sections.map((item) => item.label + ' · ' + item.title),
      'section',
    ),
  bookmark: toggleBookmark,
  highlight: () => {
    highlighted = !highlighted;
    paper.classList.toggle('highlight', highlighted);
    $('[data-action="highlight"]').setAttribute('aria-pressed', highlighted);
    if (highlighted) reveal();
  },
  minus: () => resize(zoom - 10),
  plus: () => resize(zoom + 10),
  reset: () => resize(100),
  prev: () => showLocation({ id: 'scope' }),
  next: () => showLocation(citation('fees')),
  examples: () => list('Câu hỏi mẫu', examples, 'example'),
  history: () =>
    list(
      'Lịch sử câu hỏi',
      recent.map((item) => item.question),
      'recent',
    ),
  new: () => {
    current = undefined;
    highlighted = false;
    showLocation(position);
    input.value = '';
    reading.innerHTML = `<h3>Bạn muốn hỏi gì về văn bản?</h3>${choices(examples)}`;
    input.focus();
  },
  copy: async () => {
    const text = answerText();
    try {
      await navigator.clipboard.writeText(text);
      toast('Đã sao chép câu trả lời và nguồn');
    } catch {
      modal('Chọn nội dung để sao chép', '<p class="copied"></p>');
      $('.copied').textContent = text;
    }
  },
};
document.addEventListener('click', (event) => {
  const control = event.target.closest('button');
  if (!control) return;
  const data = control.dataset;
  if (data.action) actions[data.action]();
  if (data.pane) {
    setPane(data.pane);
    if (data.pane === 'document') reveal();
  }
  if (data.cell) ask(demo.cellQuestion(...data.cell.split(',').map(Number)));
  if (data.column) openLocation({ id: 'fees', row: current.row, cols: [Number(data.column)] });
  if (data.source) openLocation(citation(data.source));
  if (data.saved) openLocation(bookmarks[data.saved]);
  if (data.section) openLocation(citation(sections[data.section].id));
  if (data.example) ask(examples[data.example]);
  if (data.suggestion) ask((current?.suggestions || examples)[data.suggestion]);
  if (data.recent) showAnswer(recent[data.recent]);
});
input.addEventListener('keydown', (event) => {
  if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    input.form.requestSubmit();
  }
});
input.form.addEventListener('submit', (event) => {
  event.preventDefault();
  ask(input.value.trim());
  input.value = '';
});
ask(examples[0]);
