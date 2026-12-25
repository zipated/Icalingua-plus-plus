const assert = require('node:assert/strict')
const Module = require('node:module')
const { EventEmitter } = require('node:events')

const OnebotClient = require('../clients/OnebotClient').default

function createClient() {
    const client = new OnebotClient('ws://127.0.0.1:3001')
    const sent = []
    client.socket = { send: (raw) => sent.push(JSON.parse(raw)) }
    return { client, sent }
}

const replyOk = async (client, frame, data) => {
    await client.handleWebSocketMessage(JSON.stringify({ status: 'ok', data, echo: frame.echo }))
}

async function testClientWireParams() {
    {
        const { client, sent } = createClient()
        const promise = client.getGroupMessageHistory(12345, -98765)
        assert.equal(sent[0].action, 'get_group_msg_history')
        assert.equal(sent[0].params.message_id, -98765)
        assert.equal(sent[0].params.reverse_order, true)
        assert.equal(sent[0].params.count, 20)
        await replyOk(client, sent[0], { messages: [] })
        await promise
    }
    {
        const { client, sent } = createClient()
        const promise = client.getPrivateMessageHistory(67890, 555)
        assert.equal(sent[0].action, 'get_friend_msg_history')
        assert.equal(sent[0].params.message_id, 555)
        assert.equal(sent[0].params.reverse_order, true)
        await replyOk(client, sent[0], { messages: [] })
        await promise
    }
    {
        const { client, sent } = createClient()
        const p1 = client.setGroupRemark(12345, '群备注')
        assert.equal(sent[0].action, 'set_group_remark')
        assert.deepEqual(sent[0].params, { group_id: 12345, remark: '群备注' })
        await replyOk(client, sent[0], null)

        const p2 = client.setFriendRemark(67890, '好友备注')
        assert.equal(sent[1].action, 'set_friend_remark')
        assert.deepEqual(sent[1].params, { user_id: 67890, remark: '好友备注' })
        await replyOk(client, sent[1], null)
        await Promise.all([p1, p2])
    }
    {
        const { client, sent } = createClient()
        const promise = client.getGroupFileUrl(12345, 'file-uuid-1')
        assert.equal(sent[0].action, 'get_group_file_url')
        assert.deepEqual(sent[0].params, { group_id: 12345, file_id: 'file-uuid-1' })
        assert.equal('busid' in sent[0].params, false, '未指定 busid 时不能发 busid:0，交由服务端默认 102')
        await replyOk(client, sent[0], { url: 'https://example.com/ftn_handler/abc' })
        assert.equal((await promise).url, 'https://example.com/ftn_handler/abc')
    }
    {
        const { client, sent } = createClient()
        const promise = client.getStrangerInfo(67890, true)
        const data = { user_id: 67890, nickname: 'Alice', remark: '', sex: 'female', age: 0, long_nick: 'Meow 签名' }
        await replyOk(client, sent[0], data)
        const info = await promise
        assert.equal(info.long_nick, 'Meow 签名')
    }
}

function loadAdapterWithFakes() {
    const calls = {
        setGroupLeave: [],
        setGroupAnonymousBan: [],
        setGroupRemark: [],
        setFriendRemark: [],
        gfsUpload: [],
        getGroupFileUrl: [],
        strangerInfo: [],
    }
    const errors = []
    let failRemark = false
    let failGroupFileUrl = false

    class FakeBot extends EventEmitter {
        constructor() {
            super()
            this.isMeow = true
        }
        async connect() {}
        async getLoginInfo() {
            return { user_id: 10000, nickname: 'SelfBot' }
        }
        async detectBackend() {
            return { appName: 'Meow', appVersion: '0.18.1', isMeow: true }
        }
        async getRkey() {
            return []
        }
        async getStatus() {
            return { online: true, good: true }
        }
        async getVersionInfo() {
            return { app_name: 'Meow', app_version: '0.18.1' }
        }
        async setGroupLeave(gin, isDismiss) {
            calls.setGroupLeave.push([gin, isDismiss])
        }
        async setGroupAnonymousBan(gin, flag, duration) {
            calls.setGroupAnonymousBan.push([gin, flag, duration])
        }
        async setGroupRemark(gin, remark) {
            if (failRemark) throw new Error('no permission')
            calls.setGroupRemark.push([gin, remark])
        }
        async setFriendRemark(uin, remark) {
            calls.setFriendRemark.push([uin, remark])
        }
        async gfsUpload(groupId, file, name, folderId) {
            calls.gfsUpload.push([groupId, file, name, folderId])
        }
        async getGroupFileUrl(groupId, fileId, busid) {
            calls.getGroupFileUrl.push([groupId, fileId, busid])
            if (failGroupFileUrl) throw new Error('group file url failed: retCode 100')
            return { url: 'https://example.com/download/' + fileId }
        }
        async getStrangerInfo(userId) {
            calls.strangerInfo.push(userId)
            return { user_id: userId, nickname: 'User' + userId, long_nick: '签名-' + userId, sex: 'male', age: 18 }
        }
        async getFriendList() {
            return [{ user_id: 42, nickname: 'F42', remark: '备注42' }]
        }
    }

    let botInstance
    class FakeOnebotClient extends FakeBot {
        constructor() {
            super()
            botInstance = this
        }
    }

    class FakeStorage {
        onUpgradeProgress() {}
        async connect() {}
        async getAllRooms() {
            return []
        }
        async getRoom() {
            return null
        }
    }

    const origLoad = Module._load
    Module._load = function (request, parent, isMain) {
        if (request.endsWith('/clients/OnebotClient') || request === '../clients/OnebotClient') {
            return { __esModule: true, default: FakeOnebotClient }
        }
        if (request.includes('storage-providers/SQLStorageProvider')) {
            return { __esModule: true, default: FakeStorage }
        }
        if (request.endsWith('/providers/configManager') || request === '../providers/configManager') {
            return { config: { onebot: 'ws://fake:3001' }, userConfig: {}, saveUserConfig: () => {} }
        }
        if (request.endsWith('/providers/socketIoProvider') || request === '../providers/socketIoProvider') {
            return { broadcast: () => {}, broadcastDatabaseUpgradeProgress: () => {}, getClientsCount: () => 0 }
        }
        return origLoad.call(this, request, parent, isMain)
    }

    const origSetInterval = global.setInterval
    global.setInterval = () => ({ unref() {} })
    try {
        const adapter = require('../adapters/onebotAdapter').default
        const clients = require('../utils/clients').default
        const origMessageError = clients.messageError
        const origSendRoomSnapshot = clients.sendRoomSnapshot
        clients.messageError = (msg) => errors.push(msg)
        clients.sendRoomSnapshot = async () => {}
        return {
            adapter,
            clients,
            calls,
            errors,
            bot: () => botInstance,
            restoreClients: () => {
                clients.messageError = origMessageError
                clients.sendRoomSnapshot = origSendRoomSnapshot
            },
            setFailRemark: (v) => {
                failRemark = v
            },
            setFailGroupFileUrl: (v) => {
                failGroupFileUrl = v
            },
            finish: (restoreModuleLoad) => {
                Module._load = restoreModuleLoad ? origLoad : Module._load
            },
            restoreLoad: () => {
                Module._load = origLoad
            },
        }
    } finally {
        global.setInterval = origSetInterval
    }
}

async function testAdapterAgainstMeow() {
    const env = loadAdapterWithFakes()
    try {
        await env.adapter.createBot({ storageType: 'sqlite', username: '10000' })
        const { adapter, calls, errors, clients, bot } = env

        await adapter.acquireGfs(12345).upload('/tmp/report.pdf', 'folder-1', '报告.pdf')
        assert.deepEqual(calls.gfsUpload[0], [12345, '/tmp/report.pdf', '报告.pdf', 'folder-1'])
        await adapter.acquireGfs(12345).upload('/tmp/report.pdf', undefined, undefined)
        assert.deepEqual(calls.gfsUpload[1], [12345, '/tmp/report.pdf', 'report.pdf', '/'])

        const self = await new Promise((resolve) => adapter.getSelfProfile(resolve))
        assert.equal(self.ok, true)
        assert.equal(self.profile.signature, '签名-10000')

        const user = await new Promise((resolve) => adapter.getUserProfile(42, resolve))
        assert.equal(user.signature, '签名-42')
        assert.equal(user.remark, '备注42')

        adapter.setGroupLeave(-12345, true)
        assert.equal(calls.setGroupLeave.length, 0, 'Meow 下解散群聊不能退化成退群')
        assert.ok(errors.some((e) => e.includes('不支持解散群聊')))

        adapter.setGroupAnonymousBan(-12345, 'anon-flag', 600)
        assert.equal(calls.setGroupAnonymousBan.length, 0, 'Meow 匿名禁言是空桩，不能假报成功')

        adapter.setGroupLeave(-12345, false)
        await new Promise((r) => setImmediate(r))
        assert.deepEqual(calls.setGroupLeave, [[-12345, false]])

        const metaOk = await new Promise((resolve) => adapter.getGroupFileMeta(12345, 'file-uuid-1', resolve))
        assert.deepEqual(metaOk, { url: 'https://example.com/download/file-uuid-1' })
        assert.deepEqual(calls.getGroupFileUrl[0], [12345, 'file-uuid-1', undefined])

        env.setFailGroupFileUrl(true)
        // 取链失败必须照样回调 resolve，不能挂起 processMessage / 下载流程
        const metaFail = await new Promise((resolve, reject) => {
            const timer = setTimeout(() => reject(new Error('getGroupFileMeta 失败时未回调 resolve')), 1000)
            adapter.getGroupFileMeta(12345, 'bad-file', (meta) => {
                clearTimeout(timer)
                resolve(meta)
            })
        })
        assert.deepEqual(metaFail, { name: 'group file url failed: retCode 100', url: 'error' })
        env.setFailGroupFileUrl(false)

        bot().isMeow = false
        adapter.setGroupLeave(-12345, true)
        adapter.setGroupAnonymousBan(-12345, 'anon-flag', 600)
        await new Promise((r) => setImmediate(r))
        assert.deepEqual(calls.setGroupLeave[1], [-12345, true])
        assert.deepEqual(calls.setGroupAnonymousBan, [[-12345, 'anon-flag', 600]])
        bot().isMeow = true

        adapter.setGroupRemark(-12345, '新群备注')
        adapter.setFriendRemark(42, '新好友备注')
        await new Promise((r) => setImmediate(r))
        assert.deepEqual(calls.setGroupRemark, [[-12345, '新群备注']])
        assert.deepEqual(calls.setFriendRemark, [[42, '新好友备注']])

        env.setFailRemark(true)
        adapter.setGroupRemark(-12345, '会失败')
        await new Promise((r) => setTimeout(r, 10))
        assert.ok(errors.some((e) => e.includes('设置群备注失败') && e.includes('no permission')))
    } finally {
        env.restoreClients()
        env.restoreLoad()
    }
}

async function run() {
    await testClientWireParams()
    await testAdapterAgainstMeow()
    console.log('meow api compat ok')
    process.exit(0)
}

run().catch((error) => {
    console.error(error)
    process.exit(1)
})
