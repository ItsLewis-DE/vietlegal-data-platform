const test = require('node:test');
const assert = require('node:assert/strict');
const demo = require('./demo.js');

test('All 12 table cells return the requested value and the correct source', () => {
  demo.levels.forEach((_, row) =>
    demo.areas.forEach((_, col) => {
      const answer = demo.answer(demo.cellQuestion(row, col));
      assert.equal(answer.row, row);
      assert.deepEqual(answer.cols, [col]);
      assert.equal(answer.amount, demo.amount(row, col));
      assert.deepEqual(answer.refs, ['fees', 'region']);
    }),
  );
});
test('Follow-up keeps the level and replaces the area', () => {
  const first = demo.answer(demo.examples[0]);
  assert.equal(first.amount, '180.000');
  const next = demo.answer('Con o nong thon thi sao?', first);
  assert.equal(next.amount, '120.000');
  assert.equal(next.row, 1);
  assert.deepEqual(next.cols, [1]);
});
test('Comparison highlights only requested columns', () => {
  assert.deepEqual(demo.answer('So sánh THCS ở thành thị và miền núi').cols, [0, 2]);
  assert.deepEqual(demo.answer(demo.examples[1]).cols, [0, 1, 2]);
});
test('Questions with missing or unsupported information do not produce a fee', () => {
  for (const question of [
    'Học phí bao nhiêu?',
    'Mẫu giáo ở thành thị',
    'Giá nhà ở thành thị',
    'Điều 99',
    'Miễn học phí nhà trẻ thành thị',
    'Bệnh viện',
  ]) {
    const answer = demo.answer(question);
    assert.equal(answer.amount, undefined);
    assert.ok(answer.suggestions.length);
  }
  assert.equal(demo.answer('Nông thôn', demo.answer('Nhà trẻ')).amount, '80.000');
});
test('Each legal example points to its own article', () => {
  demo.articles.forEach((article, i) => {
    const result = demo.answer(demo.examples[3 + i]);
    assert.deepEqual(result.refs, [article.id]);
    assert.equal(result.message, article.text);
  });
});
