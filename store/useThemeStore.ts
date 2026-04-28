import { create } from 'zustand';
import AsyncStorage from '@react-native-async-storage/async-storage';
import { Colors } from '@/constants/Colors';

type ColorScheme = 'light' | 'dark' | 'system';

interface ThemeState {
  colorScheme: ColorScheme;
  systemScheme: 'light' | 'dark';
  colors: typeof Colors.light;
  isDark: boolean;
  setColorScheme: (scheme: ColorScheme) => Promise<void>;
  setSystemScheme: (scheme: 'light' | 'dark') => void;
}

export const useThemeStore = create<ThemeState>((set, get) => ({
  colorScheme: 'system',
  systemScheme: 'light',
  colors: Colors.light,
  isDark: false,

  setColorScheme: async (scheme) => {
    await AsyncStorage.setItem('vyva_color_scheme', scheme);
    const { systemScheme } = get();
    const effective = scheme === 'system' ? systemScheme : scheme;
    set({
      colorScheme: scheme,
      colors: Colors[effective],
      isDark: effective === 'dark',
    });
  },

  setSystemScheme: (scheme) => {
    const { colorScheme } = get();
    if (colorScheme === 'system') {
      set({ systemScheme: scheme, colors: Colors[scheme], isDark: scheme === 'dark' });
    } else {
      set({ systemScheme: scheme });
    }
  },
}));
