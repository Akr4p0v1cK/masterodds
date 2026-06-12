import WebSocket from 'ws';

export class StatsGateway {
  private wsUrl: string;
  private ws: WebSocket | null = null;

  constructor(wsUrl: string) {
    this.wsUrl = wsUrl;
  }

  public connect() {
    console.log(`[Ingestion Gateway] Conectando ao feed em tempo real: ${this.wsUrl}`);
    this.ws = new WebSocket(this.wsUrl);

    this.ws.on('open', () => {
      console.log('[Ingestion Gateway] Conexão estabelecida com sucesso.');
      // Envia autenticação ou subscription payload se necessário
    });

    this.ws.on('message', (data: WebSocket.Data) => {
      try {
        const payload = JSON.parse(data.toString());
        this.processEvent(payload);
      } catch (err) {
        console.error('[Ingestion Gateway] Erro ao parsear evento:', err);
      }
    });

    this.ws.on('close', () => {
      console.warn('[Ingestion Gateway] Conexão perdida. Tentando reconectar em 5s...');
      setTimeout(() => this.connect(), 5000);
    });

    this.ws.on('error', (err) => {
      console.error('[Ingestion Gateway] Erro no WebSocket:', err);
    });
  }

  private processEvent(event: any) {
    console.log(`[Ingestion Gateway] Novo evento esportivo recebido para a partida: ${event.matchId}`);
    // Aqui seria feita a normalização e publicação no Redis ou Kafka
  }
}
