import { create } from 'zustand';
import AsyncStorage from '@react-native-async-storage/async-storage';
import type { Habit, HabitFrequency } from '@/types';
import { MOCK_HABITS } from '@/constants/mockData';

const STORAGE_KEY = 'vyva_habits';
const uid = () => `h_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
const todayStr = () => new Date().toISOString().split('T')[0];

interface HabitState {
  habits: Habit[];
  loaded: boolean;
  load: () => Promise<void>;
  addHabit: (habit: Omit<Habit, 'id' | 'streak' | 'longestStreak' | 'completedDates' | 'createdAt'>) => Promise<void>;
  updateHabit: (id: string, updates: Partial<Habit>) => Promise<void>;
  deleteHabit: (id: string) => Promise<void>;
  toggleHabitToday: (id: string) => Promise<void>;
  isCompletedToday: (id: string) => boolean;
  getHabitsForToday: () => Habit[];
  getTodayCompletionRate: () => number;
}

const recalcStreak = (dates: string[]): number => {
  if (!dates.length) return 0;
  const sorted = [...dates].sort().reverse();
  const today = todayStr();
  let streak = 0;
  let check = sorted[0] === today ? today : null;
  if (!check) {
    const yesterday = new Date();
    yesterday.setDate(yesterday.getDate() - 1);
    check = yesterday.toISOString().split('T')[0];
    if (sorted[0] !== check) return 0;
  }
  for (const date of sorted) {
    const expected = new Date(check);
    expected.setDate(expected.getDate() - streak);
    if (date === expected.toISOString().split('T')[0]) {
      streak++;
    } else {
      break;
    }
  }
  return streak;
};

const save = async (habits: Habit[]) => {
  await AsyncStorage.setItem(STORAGE_KEY, JSON.stringify(habits));
};

export const useHabitStore = create<HabitState>((set, get) => ({
  habits: [],
  loaded: false,

  load: async () => {
    if (get().loaded) return;
    try {
      const raw = await AsyncStorage.getItem(STORAGE_KEY);
      const habits = raw ? JSON.parse(raw) : MOCK_HABITS;
      if (!raw) await save(MOCK_HABITS);
      set({ habits, loaded: true });
    } catch {
      set({ habits: MOCK_HABITS, loaded: true });
    }
  },

  addHabit: async (data) => {
    const habit: Habit = {
      ...data,
      id: uid(),
      streak: 0,
      longestStreak: 0,
      completedDates: [],
      createdAt: todayStr(),
    };
    const habits = [...get().habits, habit];
    set({ habits });
    await save(habits);
  },

  updateHabit: async (id, updates) => {
    const habits = get().habits.map((h) => (h.id === id ? { ...h, ...updates } : h));
    set({ habits });
    await save(habits);
  },

  deleteHabit: async (id) => {
    const habits = get().habits.filter((h) => h.id !== id);
    set({ habits });
    await save(habits);
  },

  toggleHabitToday: async (id) => {
    const today = todayStr();
    const habits = get().habits.map((h) => {
      if (h.id !== id) return h;
      const alreadyDone = h.completedDates.includes(today);
      const completedDates = alreadyDone
        ? h.completedDates.filter((d) => d !== today)
        : [...h.completedDates, today];
      const streak = recalcStreak(completedDates);
      const longestStreak = Math.max(h.longestStreak, streak);
      return { ...h, completedDates, streak, longestStreak };
    });
    set({ habits });
    await save(habits);
  },

  isCompletedToday: (id) => {
    const habit = get().habits.find((h) => h.id === id);
    return habit ? habit.completedDates.includes(todayStr()) : false;
  },

  getHabitsForToday: () => {
    const dayOfWeek = new Date().getDay();
    return get().habits.filter((h) => {
      if (h.frequency === 'daily') return true;
      if (h.frequency === 'weekdays') return dayOfWeek >= 1 && dayOfWeek <= 5;
      if (h.frequency === 'weekends') return dayOfWeek === 0 || dayOfWeek === 6;
      if (h.frequency === 'custom') return h.customDays?.includes(dayOfWeek) ?? false;
      return true;
    });
  },

  getTodayCompletionRate: () => {
    const todayHabits = get().getHabitsForToday();
    if (!todayHabits.length) return 0;
    const completed = todayHabits.filter((h) => h.completedDates.includes(todayStr()));
    return Math.round((completed.length / todayHabits.length) * 100);
  },
}));
