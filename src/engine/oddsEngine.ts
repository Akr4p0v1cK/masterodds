export interface MatchStats {
  matchId: string;
  homeTeam: string;
  awayTeam: string;
  minute: number;
  homeGoals: number;
  awayGoals: number;
  recentShotsOnGoal: number; // Últimos 10 minutos
  pressureIndex: number; // Escala 0-100 calculada
}

export interface MarketOdd {
  matchId: string;
  marketName: string; // Ex: 'Over 1.5 Gols'
  oddValue: number; // Ex: 1.85
  bookmaker: string;
}

export class OddsEngine {
  /**
   * Calcula a probabilidade de um evento com base em métricas in-play.
   * No MVP, é baseado em regras empíricas. Em escala, pode usar modelos estatísticos preditivos (Poisson, ML).
   */
  public calculateProbability(stats: MatchStats): number {
    let probability = 0.3; // Baseline básico de gol

    // Fatores de pressão do jogo em tempo real (obtidos da Opta/Sportradar)
    if (stats.recentShotsOnGoal >= 3) {
      probability += 0.25; // Alta pressão ofensiva
    }
    if (stats.pressureIndex > 70) {
      probability += 0.15;
    }
    if (stats.minute > 75 && stats.homeGoals === stats.awayGoals) {
      probability += 0.10; // Times pressionando pelo gol de desempate
    }

    return Math.min(probability, 0.95); // Teto de 95%
  }

  /**
   * Avalia se uma odd do mercado possui valor matemático (Value Bet)
   * Fórmula: (Odd da Casa * Probabilidade Estimada) > Limite (ex: 1.10)
   */
  public evaluateValueBet(odd: MarketOdd, probability: number): boolean {
    const expectedValue = odd.oddValue * probability;
    const valueThreshold = 1.12; // 12% de margem sobre a casa

    return expectedValue > valueThreshold;
  }
}
