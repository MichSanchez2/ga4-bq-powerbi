import React from 'react';
import { View, StyleSheet, ViewStyle } from 'react-native';
import { useTheme } from '@/hooks/useTheme';

interface ProgressBarProps {
  progress: number;
  color?: string;
  height?: number;
  style?: ViewStyle;
  animated?: boolean;
}

export const ProgressBar = ({
  progress,
  color,
  height = 6,
  style,
}: ProgressBarProps) => {
  const { colors } = useTheme();
  const clamp = Math.max(0, Math.min(100, progress));
  const barColor = color ?? colors.primary;

  return (
    <View
      style={[styles.track, { backgroundColor: colors.borderSubtle, height }, style]}
    >
      <View
        style={[
          styles.fill,
          {
            backgroundColor: barColor,
            width: `${clamp}%`,
            height,
            borderRadius: height,
          },
        ]}
      />
    </View>
  );
};

const styles = StyleSheet.create({
  track: {
    borderRadius: 99,
    overflow: 'hidden',
    width: '100%',
  },
  fill: {
    borderRadius: 99,
  },
});
