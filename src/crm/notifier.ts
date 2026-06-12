import axios from 'axios';

export interface AlertPayload {
  matchName: string;
  marketName: string;
  oddValue: number;
  probability: number;
  reason: string;
}

export class Notifier {
  private telegramBotToken: string;
  private telegramChatId: string;
  private crmWebhookUrl: string | null;

  constructor() {
    this.telegramBotToken = process.env.TELEGRAM_BOT_TOKEN || '';
    this.telegramChatId = process.env.TELEGRAM_CHAT_ID || '';
    this.crmWebhookUrl = process.env.CRM_WEBHOOK_URL || null;
  }

  /**
   * Dispara o palpite direto para o canal de assinantes do Telegram (MVP)
   */
  public async sendToTelegram(payload: AlertPayload): Promise<void> {
    if (!this.telegramBotToken || !this.telegramChatId) {
      console.warn('[Notifier] Telegram não configurado no .env. Ignorando envio.');
      return;
    }

    const message = `
🚨 *PALPITE DE VALOR DETECTADO* 🚨

⚽ *Partida:* ${payload.matchName}
📈 *Mercado:* ${payload.marketName}
📊 *Odd Atual:* **${payload.oddValue.toFixed(2)}**
🎯 *Confiança:* ${(payload.probability * 100).toFixed(0)}%

💡 *Análise:* ${payload.reason}
    `;

    try {
      const url = `https://api.telegram.org/bot${this.telegramBotToken}/sendMessage`;
      await axios.post(url, {
        chat_id: this.telegramChatId,
        text: message,
        parse_mode: 'Markdown'
      });
      console.log(`[Notifier] Palpite enviado com sucesso ao canal do Telegram!`);
    } catch (err: any) {
      console.error('[Notifier] Erro ao enviar mensagem para o Telegram:', err.message);
    }
  }

  /**
   * Dispara o webhook para o CRM de iGaming (Fast Track, Smartico, Optimove)
   */
  public async sendToCRM(payload: AlertPayload): Promise<void> {
    if (!this.crmWebhookUrl) {
      console.log('[Notifier] CRM Webhook URL não configurada. Ignorando envio corporativo.');
      return;
    }

    try {
      await axios.post(this.crmWebhookUrl, {
        event: 'value_bet_detected',
        timestamp: new Date().toISOString(),
        data: {
          match: payload.matchName,
          market: payload.marketName,
          odd: payload.oddValue,
          probability: payload.probability,
          insights: payload.reason
        }
      });
      console.log('[Notifier] Evento injetado com sucesso no CRM.');
    } catch (err: any) {
      console.error('[Notifier] Erro ao enviar dados ao CRM:', err.message);
    }
  }
}
