import dotenv from 'dotenv';
import { StatsGateway } from './gateway/statsGateway';
import { OddsEngine, MatchStats, MarketOdd } from './engine/oddsEngine';
import { Notifier } from './crm/notifier';

// Carrega variáveis do arquivo .env
dotenv.config();

console.log('=== INICIANDO MOTOR DE ANÁLISE MASTERODD\'S ===');

const engine = new OddsEngine();
const notifier = new Notifier();

// Exemplo didático de simulação de processamento de evento in-play
function simulateMatchEvent() {
  const sampleStats: MatchStats = {
    matchId: 'match_123456',
    homeTeam: 'Flamengo',
    awayTeam: 'Palmeiras',
    minute: 78,
    homeGoals: 0,
    awayGoals: 0,
    recentShotsOnGoal: 4, // Flamengo pressionando muito nos últimos minutos
    pressureIndex: 82
  };

  const sampleOdd: MarketOdd = {
    matchId: 'match_123456',
    marketName: 'Over 0.5 Gols',
    oddValue: 1.95, // A odd subiu por estar perto do fim do jogo
    bookmaker: 'Bet365'
  };

  console.log(`\n[Simulador] Analisando partida: ${sampleStats.homeTeam} vs ${sampleStats.awayTeam} (${sampleStats.minute}')`);
  
  // 1. Calcula probabilidade in-play
  const probability = engine.calculateProbability(sampleStats);
  console.log(`[Simulador] Probabilidade estimada de gol nos minutos finais: ${(probability * 100).toFixed(1)}%`);

  // 2. Avalia valor matemático
  const isValueBet = engine.evaluateValueBet(sampleOdd, probability);
  console.log(`[Simulador] A odd de ${sampleOdd.oddValue} possui valor matemático? ${isValueBet ? 'SIM' : 'NÃO'}`);

  if (isValueBet) {
    // 3. Dispara alertas
    notifier.sendToTelegram({
      matchName: `${sampleStats.homeTeam} vs ${sampleStats.awayTeam}`,
      marketName: sampleOdd.marketName,
      oddValue: sampleOdd.oddValue,
      probability: probability,
      reason: `Flamengo com ${sampleStats.recentShotsOnGoal} chutes a gol recentes no 2º tempo. Pressão alta (${sampleStats.pressureIndex}/100) contra Palmeiras retrancado.`
    });

    notifier.sendToCRM({
      matchName: `${sampleStats.homeTeam} vs ${sampleStats.awayTeam}`,
      marketName: sampleOdd.marketName,
      oddValue: sampleOdd.oddValue,
      probability: probability,
      reason: 'Pressão ofensiva alta nos minutos finais identificada via Opta/Sportradar.'
    });
  }
}

// Inicializa o Gateway de Ingestão (aqui usaria uma URL de websocket real definida nas variáveis de ambiente)
const socketUrl = process.env.WS_FEED_URL || 'wss://echo.websocket.org';
const gateway = new StatsGateway(socketUrl);

gateway.connect();

// Executa uma simulação para fins de demonstração
setTimeout(() => {
  simulateMatchEvent();
}, 2000);
