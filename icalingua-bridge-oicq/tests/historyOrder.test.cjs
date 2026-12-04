const assert = require('node:assert/strict')
const test = require('node:test')

const { sortHistoryOldestFirst } = require('../utils/historyOrder')

test('倒序历史翻成最早的在前', () => {
    const messages = [
        { _id: 3, time: 3000 },
        { _id: 2, time: 2000 },
        { _id: 1, time: 1000 },
    ]
    assert.deepEqual(
        sortHistoryOldestFirst(messages).map((message) => message._id),
        [1, 2, 3],
    )
})

test('缺时间戳的当作最早，且不改原数组', () => {
    const messages = [{ _id: 2, time: 2000 }, { _id: 1 }]
    const sorted = sortHistoryOldestFirst(messages)
    assert.deepEqual(
        sorted.map((message) => message._id),
        [1, 2],
    )
    assert.deepEqual(
        messages.map((message) => message._id),
        [2, 1],
    )
})
