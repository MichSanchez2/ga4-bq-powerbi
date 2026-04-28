import React from 'react';
import { View, Text, TouchableOpacity, StyleSheet } from 'react-native';
import { Ionicons } from '@expo/vector-icons';
import { useTheme } from '@/hooks/useTheme';
import type { SmartAlert } from '@/types';

const ICON_MAP: Record<string, keyof typeof Ionicons.glyphMap> = {
  overload: 'warning-outline',
  unscheduled: 'calendar-outline',
  abandoned_habit: 'repeat-outline',
  empty_day: 'sunny-outline',
  behind_schedule: 'time-outline',
  great_progress: 'star-outline',
};

const COLOR_MAP: Record<string, string> = {
  high: '#F43F5E',
  medium: '#F59E0B',
  low: '#10B981',
};

interface SmartAlertsProps {
  alerts: SmartAlert[];
}

export const SmartAlerts = ({ alerts }: SmartAlertsProps) => {
  const { colors } = useTheme();
  if (!alerts.length) return null;

  return (
    <View style={styles.container}>
      {alerts.map((alert) => {
        const iconColor = COLOR_MAP[alert.priority];
        const bg = `${iconColor}15`;
        return (
          <View
            key={alert.id}
            style={[styles.alert, { backgroundColor: bg, borderColor: `${iconColor}30` }]}
          >
            <Ionicons
              name={ICON_MAP[alert.type] ?? 'information-circle-outline'}
              size={16}
              color={iconColor}
            />
            <Text style={[styles.message, { color: colors.text }]} numberOfLines={2}>
              {alert.message}
            </Text>
          </View>
        );
      })}
    </View>
  );
};

const styles = StyleSheet.create({
  container: {
    gap: 8,
  },
  alert: {
    flexDirection: 'row',
    alignItems: 'flex-start',
    gap: 10,
    padding: 12,
    borderRadius: 12,
    borderWidth: 1,
  },
  message: {
    flex: 1,
    fontSize: 13,
    lineHeight: 18,
    fontWeight: '400',
  },
});
