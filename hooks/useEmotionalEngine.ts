import { useMemo } from 'react';
import { useTaskStore } from '@/store/useTaskStore';
import { useHabitStore } from '@/store/useHabitStore';
import { buildDayInsight, getDayMessage } from '@/utils/emotionalEngine';

export const useEmotionalEngine = () => {
  const tasks = useTaskStore((s) => s.tasks);
  const habits = useHabitStore((s) => s.habits);

  const insight = useMemo(() => buildDayInsight({ tasks, habits }), [tasks, habits]);
  const dayMessage = useMemo(() => getDayMessage(), []);

  return { insight, dayMessage };
};
