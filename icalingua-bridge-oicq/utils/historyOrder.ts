import type Message from '@icalingua/types/Message'

// 各服务端的历史顺序不一样（NotRainMeow 按时间倒序返回），判重边界与下一次锚点都取最早的一条
export const sortHistoryOldestFirst = (messages: Message[]): Message[] =>
    [...messages].sort((a, b) => (Number(a.time) || 0) - (Number(b.time) || 0))
