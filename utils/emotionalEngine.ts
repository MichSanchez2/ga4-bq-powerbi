import type { Task, Habit, EmotionalState, DayInsight, SmartAlert } from '@/types';
import { DAY_MESSAGES, EMOTIONAL_MESSAGES } from '@/constants/messages';
import { todayStr } from './dateUtils';

interface EngineInput {
  tasks: Task[];
  habits: Habit[];
}

const pickRandom = <T>(arr: T[]): T => arr[Math.floor(Math.random() * arr.length)];

const getDailyMessage = (index: number) => {
  return DAY_MESSAGES[index % DAY_MESSAGES.length];
};

const getDayIndex = (): number => {
  const d = new Date();
  return d.getFullYear() * 1000 + d.getMonth() * 100 + d.getDate();
};

export const computeEmotionalState = ({ tasks, habits }: EngineInput): EmotionalState => {
  const today = todayStr();
  const pendingToday = tasks.filter((t) => t.status !== 'completed' && t.dueDate === today);
  const overdue = tasks.filter((t) => t.status !== 'completed' && t.dueDate && t.dueDate < today);
  const todayHabits = habits.filter((h) => h.completedDates.includes(today));
  const totalHabits = habits.length;

  if (pendingToday.length > 5 || overdue.length > 3) return 'stressed';
  if (overdue.length > 0 && pendingToday.length > 3) return 'pressured';
  if (pendingToday.length === 0 && totalHabits > 0 && todayHabits.length === 0) return 'unmotivated';
  if (todayHabits.length >= Math.ceil(totalHabits * 0.7)) return 'motivated';
  return 'calm';
};

export const getEmotionalMessage = (state: EmotionalState): { text: string; subtext?: string } => {
  const map: Record<EmotionalState, { text: string; subtext?: string }[]> = {
    stressed: EMOTIONAL_MESSAGES.overload,
    pressured: EMOTIONAL_MESSAGES.pressured,
    unmotivated: EMOTIONAL_MESSAGES.unmotivated,
    motivated: EMOTIONAL_MESSAGES.motivated,
    calm: EMOTIONAL_MESSAGES.calm,
  };
  return pickRandom(map[state]);
};

export const buildDayInsight = ({ tasks, habits }: EngineInput): DayInsight => {
  const today = todayStr();
  const emotionalState = computeEmotionalState({ tasks, habits });

  const todayTasks = tasks.filter((t) => t.dueDate === today);
  const completedTasks = todayTasks.filter((t) => t.status === 'completed');
  const taskCompletionRate = todayTasks.length > 0
    ? Math.round((completedTasks.length / todayTasks.length) * 100)
    : 0;

  const todayHabitsActive = habits.filter((h) => {
    const dow = new Date().getDay();
    if (h.frequency === 'daily') return true;
    if (h.frequency === 'weekdays') return dow >= 1 && dow <= 5;
    if (h.frequency === 'weekends') return dow === 0 || dow === 6;
    return true;
  });
  const completedHabits = todayHabitsActive.filter((h) => h.completedDates.includes(today));
  const habitCompletionRate = todayHabitsActive.length > 0
    ? Math.round((completedHabits.length / todayHabitsActive.length) * 100)
    : 0;

  const msg = getEmotionalMessage(emotionalState);

  const alerts = buildSmartAlerts({ tasks, habits });

  return {
    emotionalState,
    message: msg.text,
    alerts,
    taskCompletionRate,
    habitCompletionRate,
  };
};

export const buildSmartAlerts = ({ tasks, habits }: EngineInput): SmartAlert[] => {
  const alerts: SmartAlert[] = [];
  const today = todayStr();

  const overdue = tasks.filter((t) => t.status !== 'completed' && t.dueDate && t.dueDate < today);
  if (overdue.length > 0) {
    alerts.push({
      id: 'overdue',
      type: 'behind_schedule',
      message: `Tienes ${overdue.length} tarea${overdue.length > 1 ? 's' : ''} vencida${overdue.length > 1 ? 's' : ''}`,
      actionLabel: 'Ver tareas',
      priority: overdue.length > 3 ? 'high' : 'medium',
    });
  }

  const pendingToday = tasks.filter((t) => t.status !== 'completed' && t.dueDate === today);
  if (pendingToday.length > 5) {
    alerts.push({
      id: 'overload',
      type: 'overload',
      message: 'Tienes muchas tareas para hoy. Considera priorizar.',
      actionLabel: 'Priorizar',
      priority: 'high',
    });
  }

  const unscheduled = tasks.filter((t) => t.status !== 'completed' && !t.dueDate);
  if (unscheduled.length > 3) {
    alerts.push({
      id: 'unscheduled',
      type: 'unscheduled',
      message: `${unscheduled.length} tareas sin fecha. ¿Las programamos?`,
      actionLabel: 'Organizar',
      priority: 'low',
    });
  }

  const abandonedHabits = habits.filter((h) => {
    if (!h.completedDates.length) return false;
    const last = [...h.completedDates].sort().reverse()[0];
    const diff = Math.round(
      (new Date(today).getTime() - new Date(last).getTime()) / 86400000
    );
    return diff >= 3;
  });
  if (abandonedHabits.length > 0) {
    alerts.push({
      id: 'habits',
      type: 'abandoned_habit',
      message: `${abandonedHabits[0].title} lleva días sin completarse`,
      actionLabel: 'Ver hábitos',
      priority: 'medium',
    });
  }

  const completedCount = tasks.filter(
    (t) => t.completedAt === today
  ).length;
  if (completedCount >= 3) {
    alerts.push({
      id: 'progress',
      type: 'great_progress',
      message: `¡Has completado ${completedCount} tareas hoy! Sigue así.`,
      priority: 'low',
    });
  }

  return alerts.slice(0, 4);
};

export const getDayMessage = () => {
  return getDailyMessage(getDayIndex());
};
