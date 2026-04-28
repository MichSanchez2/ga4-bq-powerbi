import { create } from 'zustand';
import AsyncStorage from '@react-native-async-storage/async-storage';
import type { Routine, RoutineItem } from '@/types';
import { MOCK_ROUTINES } from '@/constants/mockData';

const STORAGE_KEY = 'vyva_routines';
const uid = () => `r_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;

interface RoutineState {
  routines: Routine[];
  loaded: boolean;
  load: () => Promise<void>;
  addRoutine: (routine: Omit<Routine, 'id'>) => Promise<void>;
  updateRoutine: (id: string, updates: Partial<Routine>) => Promise<void>;
  deleteRoutine: (id: string) => Promise<void>;
  toggleRoutineItem: (routineId: string, itemId: string) => Promise<void>;
  resetRoutine: (routineId: string) => Promise<void>;
  completeRoutine: (routineId: string) => Promise<void>;
  getCompletionRate: (routineId: string) => number;
}

const save = async (routines: Routine[]) => {
  await AsyncStorage.setItem(STORAGE_KEY, JSON.stringify(routines));
};

export const useRoutineStore = create<RoutineState>((set, get) => ({
  routines: [],
  loaded: false,

  load: async () => {
    if (get().loaded) return;
    try {
      const raw = await AsyncStorage.getItem(STORAGE_KEY);
      const routines = raw ? JSON.parse(raw) : MOCK_ROUTINES;
      if (!raw) await save(MOCK_ROUTINES);
      set({ routines, loaded: true });
    } catch {
      set({ routines: MOCK_ROUTINES, loaded: true });
    }
  },

  addRoutine: async (data) => {
    const routine: Routine = { ...data, id: uid() };
    const routines = [...get().routines, routine];
    set({ routines });
    await save(routines);
  },

  updateRoutine: async (id, updates) => {
    const routines = get().routines.map((r) => (r.id === id ? { ...r, ...updates } : r));
    set({ routines });
    await save(routines);
  },

  deleteRoutine: async (id) => {
    const routines = get().routines.filter((r) => r.id !== id);
    set({ routines });
    await save(routines);
  },

  toggleRoutineItem: async (routineId, itemId) => {
    const routines = get().routines.map((r) => {
      if (r.id !== routineId) return r;
      return {
        ...r,
        items: r.items.map((item) =>
          item.id === itemId ? { ...item, completed: !item.completed } : item
        ),
      };
    });
    set({ routines });
    await save(routines);
  },

  resetRoutine: async (routineId) => {
    const routines = get().routines.map((r) => {
      if (r.id !== routineId) return r;
      return {
        ...r,
        items: r.items.map((item) => ({ ...item, completed: false })),
      };
    });
    set({ routines });
    await save(routines);
  },

  completeRoutine: async (routineId) => {
    const today = new Date().toISOString().split('T')[0];
    const routines = get().routines.map((r) => {
      if (r.id !== routineId) return r;
      return {
        ...r,
        lastCompletedDate: today,
        items: r.items.map((item) => ({ ...item, completed: true })),
      };
    });
    set({ routines });
    await save(routines);
  },

  getCompletionRate: (routineId) => {
    const routine = get().routines.find((r) => r.id === routineId);
    if (!routine || !routine.items.length) return 0;
    const done = routine.items.filter((i) => i.completed).length;
    return Math.round((done / routine.items.length) * 100);
  },
}));
