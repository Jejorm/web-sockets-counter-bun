import { Database } from 'bun:sqlite'

const DB_PATH = process.env.DATABASE_URL || 'festival.sqlite'
const db = new Database(DB_PATH)

// Mapa para el Rate Limiting (IP -> { count, lastReset })
const rateLimitMap = new Map<string, { count: number; lastReset: number }>()
const LIMIT_PER_MINUTE = 3 // Un usuario real no compra 5 tickets por minuto normalmente

// Definir el tipo de datos para el WebSocket
type WebSocketData = {
  ip: string | undefined
}

interface TicketsSoldResult {
  tickets_sold: number
}

const server = Bun.serve<WebSocketData>({
  port: process.env.PORT || 3001,
  fetch(req, server) {
    const url = new URL(req.url)
    if (url.pathname === '/health') return new Response('ok')
    if (server.upgrade(req, { data: { ip: server.requestIP(req)?.address } }))
      return
    return new Response('Not Found', { status: 404 })
  },
  websocket: {
    open(ws) {
      ws.subscribe('tickets_channel')
      const current = db
        .query('SELECT tickets_sold FROM stats WHERE id = 1')
        .get() as TicketsSoldResult | null
      if (current) {
        ws.send(JSON.stringify({ count: current.tickets_sold }))
      }
    },
    message(ws, message) {
      const ip = ws.data?.ip || 'unknown'
      const now = Date.now()
      const userData = rateLimitMap.get(ip) || { count: 0, lastReset: now }

      // Reiniciar contador cada minuto
      if (now - userData.lastReset > 60000) {
        userData.count = 0
        userData.lastReset = now
      }

      if (userData.count >= LIMIT_PER_MINUTE) {
        ws.send(JSON.stringify({ error: 'Rate limit exceeded. Slow down!' }))
        return
      }

      const data = JSON.parse(message as string) as { action?: string }
      if (data.action === 'BUY_TICKET') {
        userData.count++
        rateLimitMap.set(ip, userData)

        db.run('UPDATE stats SET tickets_sold = tickets_sold + 1 WHERE id = 1')
        const updated = db
          .query('SELECT tickets_sold FROM stats WHERE id = 1')
          .get() as TicketsSoldResult | null
        if (updated) {
          server.publish(
            'tickets_channel',
            JSON.stringify({ count: updated.tickets_sold }),
          )
        }
      }
    },
  },
})
