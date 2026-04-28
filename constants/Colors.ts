const palette = {
  white: '#FFFFFF',
  black: '#000000',
  offWhite: '#F8F8FC',

  purple50: '#F3F0FF',
  purple100: '#E5DEFF',
  purple200: '#C4B5FD',
  purple300: '#A78BFA',
  purple400: '#8B5CF6',
  purple500: '#7C3AED',
  purple600: '#6D28D9',

  indigo400: '#818CF8',
  indigo500: '#6366F1',

  rose400: '#FB7185',
  rose500: '#F43F5E',

  amber400: '#FBBF24',
  amber500: '#F59E0B',

  emerald400: '#34D399',
  emerald500: '#10B981',

  sky400: '#38BDF8',
  sky500: '#0EA5E9',

  slate100: '#F1F5F9',
  slate200: '#E2E8F0',
  slate300: '#CBD5E1',
  slate400: '#94A3B8',
  slate500: '#64748B',
  slate600: '#475569',
  slate700: '#334155',
  slate800: '#1E293B',
  slate900: '#0F172A',
  slate950: '#020617',

  dark50: '#1A1A2E',
  dark100: '#16213E',
  dark200: '#0F3460',
  dark300: '#0A0A1A',
};

export const Colors = {
  light: {
    background: palette.offWhite,
    surface: palette.white,
    surfaceElevated: palette.white,
    border: palette.slate200,
    borderSubtle: palette.slate100,

    text: palette.slate900,
    textSecondary: palette.slate500,
    textTertiary: palette.slate400,
    textInverse: palette.white,

    primary: palette.purple400,
    primaryLight: palette.purple100,
    primaryDark: palette.purple500,

    accent: palette.indigo500,

    success: palette.emerald500,
    successLight: '#D1FAE5',

    warning: palette.amber500,
    warningLight: '#FEF3C7',

    error: palette.rose500,
    errorLight: '#FFE4E6',

    info: palette.sky500,
    infoLight: '#E0F2FE',

    tabBar: palette.white,
    tabBarBorder: palette.slate200,
    tabIconDefault: palette.slate400,
    tabIconSelected: palette.purple400,

    cardShadow: 'rgba(0,0,0,0.06)',
    overlay: 'rgba(0,0,0,0.4)',
  },
  dark: {
    background: '#0A0A12',
    surface: '#12121E',
    surfaceElevated: '#1A1A2A',
    border: '#252535',
    borderSubtle: '#1E1E2E',

    text: '#F0F0FF',
    textSecondary: '#8888AA',
    textTertiary: '#555570',
    textInverse: palette.slate900,

    primary: palette.purple300,
    primaryLight: '#2D1B69',
    primaryDark: palette.purple400,

    accent: palette.indigo400,

    success: palette.emerald400,
    successLight: '#064E3B',

    warning: palette.amber400,
    warningLight: '#451A03',

    error: palette.rose400,
    errorLight: '#4C0519',

    info: palette.sky400,
    infoLight: '#0C4A6E',

    tabBar: '#0E0E1C',
    tabBarBorder: '#1A1A2E',
    tabIconDefault: '#555570',
    tabIconSelected: palette.purple300,

    cardShadow: 'rgba(0,0,0,0.3)',
    overlay: 'rgba(0,0,0,0.7)',
  },
};

export const PRIORITY_COLORS = {
  light: {
    high: { bg: '#FFE4E6', text: '#BE123C', dot: '#F43F5E' },
    medium: { bg: '#FEF3C7', text: '#92400E', dot: '#F59E0B' },
    low: { bg: '#D1FAE5', text: '#065F46', dot: '#10B981' },
  },
  dark: {
    high: { bg: '#4C0519', text: '#FB7185', dot: '#F43F5E' },
    medium: { bg: '#451A03', text: '#FCD34D', dot: '#F59E0B' },
    low: { bg: '#064E3B', text: '#6EE7B7', dot: '#10B981' },
  },
};

export const HABIT_COLORS = [
  '#8B5CF6', '#6366F1', '#EC4899', '#F43F5E',
  '#F59E0B', '#10B981', '#0EA5E9', '#14B8A6',
];
