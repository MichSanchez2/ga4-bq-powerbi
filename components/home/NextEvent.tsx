import React from 'react';
import { View, Text, StyleSheet } from 'react-native';
import { Ionicons } from '@expo/vector-icons';
import { Card } from '@/components/ui/Card';
import { useTheme } from '@/hooks/useTheme';
import { formatTime, getDuration } from '@/utils/dateUtils';
import type { CalendarEvent } from '@/types';

interface NextEventProps {
  event: CalendarEvent;
}

export const NextEvent = ({ event }: NextEventProps) => {
  const { colors } = useTheme();
  const duration = getDuration(event.startDate, event.endDate);

  return (
    <Card>
      <Text style={[styles.sectionLabel, { color: colors.textSecondary }]}>Próximo evento</Text>
      <View style={styles.row}>
        <View style={[styles.colorDot, { backgroundColor: event.color }]} />
        <View style={styles.content}>
          <Text style={[styles.title, { color: colors.text }]} numberOfLines={1}>
            {event.title}
          </Text>
          <View style={styles.meta}>
            <Ionicons name="time-outline" size={12} color={colors.textSecondary} />
            <Text style={[styles.time, { color: colors.textSecondary }]}>
              {formatTime(event.startDate)} · {duration}
            </Text>
            {event.location && (
              <>
                <Ionicons name="location-outline" size={12} color={colors.textSecondary} />
                <Text style={[styles.time, { color: colors.textSecondary }]} numberOfLines={1}>
                  {event.location}
                </Text>
              </>
            )}
          </View>
        </View>
      </View>
    </Card>
  );
};

const styles = StyleSheet.create({
  sectionLabel: {
    fontSize: 11,
    fontWeight: '600',
    letterSpacing: 0.8,
    textTransform: 'uppercase',
    marginBottom: 12,
  },
  row: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 12,
  },
  colorDot: {
    width: 4,
    height: 44,
    borderRadius: 2,
  },
  content: { flex: 1 },
  title: {
    fontSize: 15,
    fontWeight: '600',
    marginBottom: 4,
  },
  meta: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 4,
    flexWrap: 'wrap',
  },
  time: {
    fontSize: 12,
  },
});
