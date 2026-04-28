export interface DayMessage {
  text: string;
  subtext?: string;
  category: 'start' | 'progress' | 'calm' | 'trust' | 'focus';
}

export const DAY_MESSAGES: DayMessage[] = [
  {
    text: 'No tienes que hacerlo perfecto, solo empezar.',
    subtext: 'Un pequeño paso es suficiente.',
    category: 'start',
  },
  {
    text: 'Hoy es un buen día para avanzar, aunque sea un poco.',
    subtext: 'Lo pequeño también cuenta.',
    category: 'progress',
  },
  {
    text: 'Confía en tu proceso, incluso si hoy no es perfecto.',
    subtext: 'Estás exactamente donde debes estar.',
    category: 'trust',
  },
  {
    text: 'Estás más cerca de lo que crees.',
    subtext: 'Sigue, vale la pena.',
    category: 'progress',
  },
  {
    text: 'Respira, organiza y sigue.',
    subtext: 'Una cosa a la vez.',
    category: 'calm',
  },
  {
    text: 'Tu constancia es tu superpoder.',
    subtext: 'Un día más construyendo.',
    category: 'trust',
  },
  {
    text: 'No necesitas hacer todo hoy. Solo lo importante.',
    subtext: 'Elige bien, actúa mejor.',
    category: 'focus',
  },
  {
    text: 'Cada tarea completada es una victoria.',
    subtext: 'Celébrala.',
    category: 'progress',
  },
  {
    text: 'El desorden mental se despeja con acción.',
    subtext: 'Empieza por algo pequeño.',
    category: 'start',
  },
  {
    text: 'Hoy también cuenta. Aunque no lo sientas.',
    subtext: 'El esfuerzo silencioso tiene valor.',
    category: 'trust',
  },
  {
    text: 'No es una carrera. Es un ritmo.',
    subtext: 'Encuentra el tuyo.',
    category: 'calm',
  },
  {
    text: 'Organizar es un acto de amor propio.',
    subtext: 'Tu yo futuro te lo agradecerá.',
    category: 'focus',
  },
  {
    text: 'Lo que no avanza hoy, puede avanzar mañana.',
    subtext: 'Eres humano, no una máquina.',
    category: 'calm',
  },
  {
    text: 'Pequeños avances diarios crean grandes cambios.',
    subtext: 'Confía en el proceso.',
    category: 'trust',
  },
  {
    text: 'Empieza ahora y te lo agradecerás después.',
    subtext: 'El primer paso es el más difícil.',
    category: 'start',
  },
];

export const EMOTIONAL_MESSAGES = {
  overload: [
    { text: 'Parece un día pesado. Prioricemos juntos.', subtext: 'No tienes que hacer todo a la vez.' },
    { text: 'Cuando hay mucho, elige lo esencial.', subtext: 'El resto puede esperar.' },
    { text: 'Hoy no tienes que hacer todo, solo lo importante.', subtext: 'Respira primero.' },
  ],
  unmotivated: [
    { text: 'Los días tranquilos también tienen valor.', subtext: 'No todo tiene que ser productivo.' },
    { text: 'Un pequeño avance hoy cuenta.', subtext: 'No necesitas inspiración para empezar.' },
    { text: 'Incluso en los días difíciles, puedes avanzar.', subtext: 'Solo un paso.' },
  ],
  pressured: [
    { text: 'Vas bien, incluso si no lo sientes así.', subtext: 'Tu esfuerzo es real.' },
    { text: 'Las tareas atrasadas no te definen.', subtext: 'Lo que importa es lo que haces ahora.' },
    { text: 'Respira. Primero lo primero.', subtext: 'Puedes con esto.' },
  ],
  motivated: [
    { text: 'Hoy tienes energía. Aprovéchala bien.', subtext: 'Enfócate en lo que más importa.' },
    { text: '¡Vas genial! Mantén ese ritmo.', subtext: 'Sigue así.' },
    { text: 'Estás en racha. Es un gran día para avanzar.', subtext: 'El impulso está de tu lado.' },
  ],
  calm: [
    { text: 'Un día equilibrado es un buen día.', subtext: 'Todo en orden.' },
    { text: 'Estás en el camino correcto.', subtext: 'Sigue adelante.' },
  ],
};

export const TASK_COMPLETION_MESSAGES = [
  '¡Hecho! Eso es un avance real.',
  'Tachado. Así se hace.',
  'Una menos, ¡vas bien!',
  'Completado. Momento de orgullo.',
  '¡Sí! Avanzando paso a paso.',
];

export const HABIT_STREAK_MESSAGES: Record<number, string> = {
  3: '3 días seguidos. El hábito está naciendo.',
  7: '¡Una semana! Estás construyendo algo sólido.',
  14: '2 semanas. Esto ya es parte de ti.',
  21: '21 días. Hábito formado. Eres increíble.',
  30: '¡Un mes! Esto ya es identidad.',
  60: '2 meses. Eres constancia pura.',
  100: '100 días. Leyenda.',
};
