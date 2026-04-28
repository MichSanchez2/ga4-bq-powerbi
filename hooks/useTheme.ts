import { useColorScheme } from 'react-native';
import { useEffect } from 'react';
import { useThemeStore } from '@/store/useThemeStore';

export const useTheme = () => {
  const systemScheme = useColorScheme() ?? 'light';
  const { colors, isDark, colorScheme, setSystemScheme, setColorScheme } = useThemeStore();

  useEffect(() => {
    setSystemScheme(systemScheme);
  }, [systemScheme]);

  return { colors, isDark, colorScheme, setColorScheme };
};
