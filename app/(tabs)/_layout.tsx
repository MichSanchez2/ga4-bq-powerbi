import { Tabs } from 'expo-router';
import { View, StyleSheet, TouchableOpacity } from 'react-native';
import { Ionicons } from '@expo/vector-icons';
import { useTheme } from '@/hooks/useTheme';

type TabName = 'index' | 'calendar' | 'tasks' | 'habits' | 'more';

const TAB_CONFIG: Array<{
  name: TabName;
  title: string;
  icon: keyof typeof Ionicons.glyphMap;
  iconFocused: keyof typeof Ionicons.glyphMap;
}> = [
  { name: 'index', title: 'Hoy', icon: 'home-outline', iconFocused: 'home' },
  { name: 'calendar', title: 'Calendario', icon: 'calendar-outline', iconFocused: 'calendar' },
  { name: 'tasks', title: 'Tareas', icon: 'checkmark-circle-outline', iconFocused: 'checkmark-circle' },
  { name: 'habits', title: 'Hábitos', icon: 'repeat-outline', iconFocused: 'repeat' },
  { name: 'more', title: 'Más', icon: 'grid-outline', iconFocused: 'grid' },
];

export default function TabLayout() {
  const { colors } = useTheme();

  return (
    <Tabs
      screenOptions={{
        headerShown: false,
        tabBarStyle: {
          backgroundColor: colors.tabBar,
          borderTopColor: colors.tabBarBorder,
          borderTopWidth: 1,
          height: 80,
          paddingBottom: 12,
          paddingTop: 8,
        },
        tabBarActiveTintColor: colors.tabIconSelected,
        tabBarInactiveTintColor: colors.tabIconDefault,
        tabBarLabelStyle: {
          fontSize: 10,
          fontWeight: '500',
          letterSpacing: 0.2,
        },
      }}
    >
      {TAB_CONFIG.map((tab) => (
        <Tabs.Screen
          key={tab.name}
          name={tab.name}
          options={{
            title: tab.title,
            tabBarIcon: ({ focused, color, size }) => (
              <Ionicons
                name={focused ? tab.iconFocused : tab.icon}
                size={22}
                color={color}
              />
            ),
          }}
        />
      ))}
    </Tabs>
  );
}
